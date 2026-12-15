package io.github.flynndi.jimmer.reactive.spring;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.spring.transaction.SpringConnectionManager;
import io.r2dbc.spi.Parameter;

class ParameterBindingTest {

    private final BindingConnection connection = new BindingConnection();

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void executorCanPreserveNullTypesBeforeDefaultUnwrapping(boolean preserveTypes) {
        var client = ReactiveJSqlClient.newBuilder().setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(SysUser.class))
                .setConnectionManager(
                        ReactiveConnectionManager.of(() -> completedFuture(connection), c -> completedFuture(null)))
                .setExecutor(preserveTypes ? R2dbcReactiveExecutor.INSTANCE : ReactiveExecutor.DEFAULT).build();
        var user = SysUserTable.$;
        var type = Expression.string().sql("pg_typeof(%v)::text", ctx -> ctx.value(new DbLiteral.DbNull(Long.class)));
        client.createQuery(user).select(type).execute().toCompletableFuture().resultNow();

        // set(path, (String) null) renders literal SQL NULL. Use a bound expression here.
        var description = Expression.string().sql("%v", ctx -> ctx.value(new DbLiteral.DbNull(String.class)));
        client.createUpdate(user).set(user.description(), description).execute().toCompletableFuture().resultNow();
        var a = SysUserDraft.$.produce(d -> d.setDescription(null));
        var b = SysUserDraft.$.produce(d -> d.setDescription("kept"));
        client.saveEntities(List.of(a, b), INSERT_ONLY, APPEND).toCompletableFuture().resultNow();

        assertBinding(connection.query, preserveTypes ? Long.class : null);
        assertBinding(connection.updates.getFirst(), preserveTypes ? String.class : null);
        assertBinding(connection.batch.getFirst(), preserveTypes ? String.class : null);
        assertEquals(List.of("kept"), connection.batch.getLast());
    }

    private static void assertBinding(List<Object> args, Class<?> type) {
        if (type == null) {
            assertNull(args.getFirst());
        } else {
            var parameter = assertInstanceOf(Parameter.class, args.getFirst());
            assertSame(type, parameter.getType().getJavaType());
            assertNull(parameter.getValue());
        }
    }

    @Test
    void explicitConnectionsForwardGeneratedKeysWithoutClaimingASpringTransaction() {
        var manager = SpringConnectionManager.forFactory(new JimmerReactiveAutoConfigurationTest.Factory())
                .toFuture().resultNow();
        assertTrue(connection.isTransactionActive());
        var key = manager.execute(connection, scoped -> {
            assertFalse(scoped.isTransactionActive());
            return scoped.insertReturningKey("insert into t(name) values (?)", List.of("book"), "book_id");
        });
        assertEquals(42L, key.toCompletableFuture().resultNow());
        assertEquals(List.of(List.of("book")), connection.updates);
    }

    @Test
    void cacheInvalidationsUseSqlNullForMissingPropertyAndReason() {
        var cache = new ReactiveTransactionCacheOperator("inventory", null, 1, () -> completedFuture(null));
        var type = ImmutableType.get(SysUser.class);
        cache.deleteAll(connection, type, List.of(1L), null).toCompletableFuture().resultNow();
        cache.recordChanges(connection, () -> false, changes -> {
            changes.accept(type.getIdProp(), 1L);
            return completedFuture(1);
        }).toCompletableFuture().resultNow();

        var table = ReactiveTransactionCacheOperator.TABLE_NAME;
        var keyInsert = "insert into " + table +
                " (data_source, entity_type, property_name, keys_json, reason) values (?, ?, null, ?, null)";
        assertEquals(List.of(keyInsert,
                "insert into " + table + " (data_source) values (?) returning id",
                keyInsert,
                "delete from " + table + " where data_source = ? and id in (?)"), connection.sql);
        var keys = List.of("inventory", SysUser.class.getName(), "[1]");
        assertEquals(List.of("inventory"), connection.query);
        assertEquals(List.of(keys, keys, List.of("inventory", 7L)), connection.updates);
    }

    private static final class BindingConnection implements ReactiveConnection {
        List<Object> query;
        List<List<Object>> batch;
        final List<List<Object>> updates = new ArrayList<>();
        final List<String> sql = new ArrayList<>();

        @Override
        public String databaseProductName() {
            return "PostgreSQL";
        }

        @Override
        public boolean isTransactionActive() {
            return true;
        }

        @Override
        public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
            this.sql.add(sql);
            query = args;
            return completedFuture(
                    new ReactiveResultSet(sql.endsWith(" returning id") ? List.of(List.of(7L)::get) : List.of()));
        }

        @Override
        public CompletionStage<Integer> update(String sql, List<Object> args) {
            this.sql.add(sql);
            updates.add(args);
            return completedFuture(1);
        }

        @Override
        public CompletionStage<Object> insertReturningKey(String sql, List<Object> args, String column) {
            assertEquals("insert into t(name) values (?)", sql);
            assertEquals("book_id", column);
            updates.add(args);
            return completedFuture(42L);
        }

        @Override
        public boolean supportsBatchReturning() {
            return true;
        }

        @Override
        public CompletionStage<List<ReactiveResultSet>> selectBatch(String sql, List<List<Object>> rows) {
            batch = rows;
            return completedFuture(List.of(new ReactiveResultSet(List.of(i -> 1L)), new ReactiveResultSet(List.of(i -> 2L))));
        }
    }
}
