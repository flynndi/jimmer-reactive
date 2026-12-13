// Jimmer Reactive: Check Jimmer's mutation validation before the connection is borrowed.
package io.github.flynndi.jimmer.reactive.vertx;

import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.query.TypedBaseQuery;
import org.babyfish.jimmer.sql.ast.query.TypedSubQuery;
import org.babyfish.jimmer.sql.dialect.DefaultDialect;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.event.TriggerType;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;

class InsertFromSelectValidationTest {

    private static final StoreTable STORE = StoreTable.$;
    private static final StoreBookTable BOOK = StoreBookTable.$;
    private int acquired;

    private ReactiveJSqlClient client(Dialect dialect) {
        return ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Store.class, StoreBook.class, TreeNode.class))
                .setDialect(dialect)
                .setTriggerType(TriggerType.TRANSACTION_ONLY)
                .setConnectionManager(ReactiveConnectionManager.of(() -> {
                    acquired++;
                    return CompletableFuture.failedFuture(new AssertionError("unexpected acquire"));
                }, connection -> CompletableFuture.completedFuture(null)))
                .build();
    }

    @AfterEach
    void noBorrow() {
        assertEquals(0, acquired);
    }

    @Test
    void rejectsUnrelatedCteReferencesAndIllegalRoots() {
        var sql = client(new PostgresDialect());
        var source = sql.createBaseQuery(STORE).addSelect(STORE.id()).asCteBaseTable();
        var invalid = sql.createQuery(source).select(BOOK.name()).execute();
        assertInstanceOf(IllegalArgumentException.class, invalid.toCompletableFuture().exceptionNow());
        assertThrows(IllegalArgumentException.class, () -> sql.createQuery(STORE.asTableEx()));
        var derived = sql.createBaseQuery(STORE).select(STORE).asBaseTable();
        assertThrows(IllegalArgumentException.class, () -> sql.createInsert(derived, source));
        assertThrows(UnsupportedOperationException.class, () -> sql.createDelete(derived));
        assertThrows(UnsupportedOperationException.class, () -> sql.createUpdate(derived));
        assertThrows(IllegalArgumentException.class, () -> sql.createInsert(STORE, BOOK));
    }

    @Test
    void nestedSourcesCannotCrossClientScopes() {
        var a = client(new PostgresDialect());
        var b = client(new PostgresDialect());
        var names = a.createBaseQuery(BOOK).addSelect(BOOK.name()).asBaseTable();
        assertScopeFailure(b.createQuery(names).select(names.get_1()).execute());
        assertScopeFailure(b.createInsert(STORE, names).set(STORE.name(), names.get_1()).execute());
        var outside = a.createSubQuery(BOOK).select(BOOK.name());
        assertScopeFailure(b.createQuery(STORE).where(STORE.name().in(outside)).select(STORE.id()).execute());
        assertThrows(IllegalArgumentException.class,
                () -> TypedSubQuery.unionAll(outside, b.createSubQuery(BOOK).select(BOOK.name())));
    }

    @Test
    void unionsCheckAllBranchesBeforeTakingOwnership() {
        var a = client(new PostgresDialect());
        var b = client(new PostgresDialect());
        var first = a.createBaseQuery(BOOK).addSelect(BOOK.name());
        var second = b.createBaseQuery(BOOK).addSelect(BOOK.name());
        assertThrows(IllegalArgumentException.class, () -> TypedBaseQuery.unionAll(first, second));
        assertDoesNotThrow(() -> TypedBaseQuery.union(first, a.createBaseQuery(STORE).addSelect(STORE.name())));
    }

    @Test
    void recursiveBranchesCannotSwitchClients() {
        var a = client(new PostgresDialect());
        var b = client(new PostgresDialect());
        var node = TreeNodeTable.$;
        var tree = TypedBaseQuery.unionAllRecursively(
                a.createBaseQuery(node).where(node.parentId().isNull()).addSelect(node.id()),
                ref -> b.createBaseQuery(node, ref, (child, parent) -> child.parentId().eq(parent.get_1()))
                        .addSelect(node.id()))
                .asCteBaseTable();
        assertScopeFailure(a.createQuery(tree).select(tree.get_1()).execute());
    }

    private static void assertScopeFailure(CompletionStage<?> stage) {
        var failure = assertInstanceOf(IllegalArgumentException.class, stage.toCompletableFuture().exceptionNow());
        assertTrue(failure.getMessage().contains("same client and connection scope"), failure::getMessage);
    }

    @Test
    void rejectsDuplicateColumnsWrongTableAndPartialKeys() {
        var sql = client(new PostgresDialect());
        var source = sql.createBaseQuery().addSelect(Expression.value("one")).asBaseTable();
        var insert = sql.createInsert(STORE, source).set(STORE.name(), source.get_1());
        assertThrows(IllegalStateException.class, () -> insert.set(STORE.name(), source.get_1()));
        assertThrows(IllegalArgumentException.class, () -> insert.set(BOOK.name(), source.get_1()));
        var invalid = insert.returning(BOOK.id()).execute();
        assertInstanceOf(IllegalArgumentException.class, invalid.toCompletableFuture().exceptionNow());

        var node = TreeNodeTable.$;
        var partialKey = sql.createUpsert(node, source)
                .key(node.name(), source.get_1())
                .insert(node.id(), Expression.value(1L))
                .execute();
        assertInstanceOf(IllegalArgumentException.class, partialKey.toCompletableFuture().exceptionNow());
    }

    @Test
    void refusesUnsupportedReturningAndTransactionListenersBeforeWriting() {
        var sql = client(DefaultDialect.INSTANCE);
        var source = sql.createBaseQuery().addSelect(Expression.value("one")).asBaseTable();
        var unsupported = sql.createInsert(STORE, source).set(STORE.name(), source.get_1())
                .returning(STORE.id()).execute();
        assertInstanceOf(ExecutionException.class, unsupported.toCompletableFuture().exceptionNow());

        var pg = client(new PostgresDialect());
        pg.getTriggers().addEntityListener(Store.class, event -> fail("unexpected trigger"));
        var names = pg.createBaseQuery(BOOK).addSelect(BOOK.name()).asBaseTable();
        var observed = pg.createInsert(STORE, names).set(STORE.name(), names.get_1()).returning(STORE.id()).execute();
        assertTrue(observed.toCompletableFuture().exceptionNow().getMessage().contains("transaction triggers"));
    }
}
