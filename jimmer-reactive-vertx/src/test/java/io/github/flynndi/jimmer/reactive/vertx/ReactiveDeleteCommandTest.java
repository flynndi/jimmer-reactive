package io.github.flynndi.jimmer.reactive.vertx;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.ast.mutation.AffectedTable;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.ast.mutation.DeleteResult;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.model.Author;
import org.babyfish.jimmer.sql.model.AuthorProps;
import org.babyfish.jimmer.sql.model.Book;
import org.babyfish.jimmer.sql.model.BookProps;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.vertx.model.offline.inheritance.Administrator;
import io.github.flynndi.jimmer.reactive.vertx.model.offline.inheritance.AdministratorMetadataProps;
import io.github.flynndi.jimmer.reactive.vertx.model.save.Store;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBook;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookProps;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreProps;

class ReactiveDeleteCommandTest {

    @Test
    void countsAnAssociationOnlyOnceForBothDirections() {
        var links = AffectedTable.of(BookProps.AUTHORS);
        var result = new DeleteResult(Map.of(AffectedTable.of(Book.class), 1, links, 2));
        assertEquals(3, result.getTotalAffectedRowCount());
        assertEquals(1, result.getAffectedRowCount(Book.class));
        assertEquals(2, result.getAffectedRowCount(links));
        assertEquals(2, result.getAffectedRowCount(BookProps.AUTHORS));
        assertEquals(2, result.getAffectedRowCount(AuthorProps.BOOKS.unwrap()));
        assertEquals(0, result.getAffectedRowCount(Author.class));
        assertThrows(UnsupportedOperationException.class, () -> result.getAffectedRowCountMap().clear());
    }

    @Test
    void emptyInputSkipsAcquisitionButStillChecksTheBoundScope() {
        var connection = new PendingInsertConnection();
        var client = connection.client();
        var empty = client.deleteByIds(Store.class, List.of()).toCompletableFuture().resultNow();
        assertEquals(new DeleteResult(Map.of()), empty);
        var escaped = client
                .withConnection(connection,
                        bound -> completedFuture(bound.getEntities().deleteAllCommand(Store.class, List.of())))
                .toCompletableFuture().resultNow();
        assertInstanceOf(IllegalStateException.class, escaped.execute().toCompletableFuture().exceptionNow());
        assertEquals(0, connection.acquired);
    }

    @Test
    void rejectsInvalidIdsAndDissociationOverridesWithoutBorrowing() {
        var connection = new PendingInsertConnection();
        var entities = connection.client().getEntities();
        assertThrows(IllegalArgumentException.class, () -> entities.deleteCommand(Store.class, List.of(1L)));
        assertThrows(IllegalArgumentException.class, () -> entities.deleteCommand(Store.class, null));
        assertThrows(IllegalArgumentException.class, () -> entities.deleteAllCommand(Store.class, List.of(1, "2")));
        assertThrows(IllegalArgumentException.class, () -> entities.deleteAllCommand(Store.class, List.of(1, 2.9)));
        assertThrows(IllegalArgumentException.class, () -> entities.deleteCommand(Store.class, BigInteger.ONE.shiftLeft(64)));
        var command = entities.deleteCommand(Store.class, 1);
        assertThrows(IllegalArgumentException.class, () -> command.setDissociateAction(
                StoreProps.BOOKS.unwrap(), DissociateAction.DELETE));
        assertThrows(IllegalArgumentException.class, () -> command.setDissociateAction(
                StoreBookProps.STORE, DissociateAction.SET_NULL));
        var admin = entities.deleteCommand(Administrator.class, 1L);
        assertThrows(IllegalArgumentException.class, () -> admin.setDissociateAction(
                AdministratorMetadataProps.ADMINISTRATOR, DissociateAction.SET_NULL));
        assertEquals(0, connection.acquired);
    }

    @Test
    void cancellationDrainsTheChildWriteWithoutDeletingTheParent() {
        var inFlight = new CompletableFuture<Integer>();
        var released = new CompletableFuture<Void>();
        var writes = new ArrayList<String>();
        var connection = new ReactiveConnection() {
            @Override
            public boolean isTransactionActive() {
                return true;
            }

            @Override
            public CompletableFuture<ReactiveResultSet> select(String sql, List<Object> args) {
                long id = sql.contains("STORE_BOOK") ? 501L : 101L;
                return completedFuture(new ReactiveResultSet(List.of(index -> id)));
            }

            @Override
            public CompletableFuture<Integer> update(String sql, List<Object> args) {
                assertEquals(List.of(501L), args);
                writes.add(sql);
                return inFlight;
            }
        };
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Store.class, StoreBook.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(ReactiveConnectionManager.of(() -> completedFuture(connection), c -> {
                    released.complete(null);
                    return completedFuture(null);
                })).build();
        var result = client.getEntities().deleteCommand(Store.class, 101L)
                .setDissociateAction(StoreBookProps.STORE, DissociateAction.DELETE).execute().toCompletableFuture();
        assertEquals(1, writes.size());
        assertTrue(writes.getFirst().startsWith("delete from STORE_BOOK "), writes::toString);
        assertTrue(result.cancel(false));
        assertFalse(released.isDone());
        assertTrue(inFlight.complete(1));
        assertTrue(released.isDone());
        assertEquals(1, writes.size());
    }

    @Test
    void strictCommandKeepsItsOwnOptionsAndSinglePassIds() {
        var connection = new PendingInsertConnection();
        var iterator = List.of(1L, 1L).iterator();
        Iterable<Long> ids = () -> iterator;
        var command = connection.client().getEntities().deleteAllCommand(StoreBook.class, ids)
                .setTransactionRequired(true);
        var derived = command.setMode(DeleteMode.LOGICAL).setTransactionRequired(false);
        assertEquals(0, connection.acquired);
        assertInstanceOf(IllegalStateException.class, command.execute().toCompletableFuture().exceptionNow());
        assertInstanceOf(UnsupportedOperationException.class, derived.execute().toCompletableFuture().exceptionNow());
        assertInstanceOf(IllegalStateException.class, command.execute().toCompletableFuture().exceptionNow());
        assertEquals(3, connection.released);
        assertTrue(connection.bindings.isEmpty());
    }
}
