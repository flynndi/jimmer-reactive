package io.github.flynndi.jimmer.reactive.testing;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.model.DatabaseItemProps;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;

public interface CacheLogTests {

    record Peer(ReactiveConnection connection, AutoCloseable close) {
    }

    ReactiveConnection session();

    void begin() throws Exception;

    void commit() throws Exception;

    void rollback() throws Exception;

    Peer peer() throws Exception;

    private static <T> T result(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(12, TimeUnit.SECONDS);
    }

    private ReactiveTransactionCacheOperator log(String source, ReactiveCacheInvalidator sink) {
        return new ReactiveTransactionCacheOperator(DatabaseProduct.fromName(session().databaseProductName()),
                source, null, 1, sink, null);
    }

    @Test
    default void cacheLogInitializesAcrossTwoSessionsInTheSameSchema() throws Exception {
        var product = DatabaseProduct.fromName(session().databaseProductName());
        var schema = switch (product) {
            case POSTGRESQL, H2 -> "public";
            case SQL_SERVER -> "dbo";
            default -> "test";
        };
        var log = new ReactiveTransactionCacheOperator(product, UUID.randomUUID().toString(), schema, 1,
                () -> completedFuture(null), null);
        begin();
        var peer = peer();
        try (var ignored = peer.close()) {
            // Start the second initializer while the first transaction still holds its DDL lock.
            var first = log.initialize(session());
            if (product == DatabaseProduct.POSTGRESQL || product == DatabaseProduct.SQL_SERVER)
                result(first);
            var second = log.initialize(peer.connection());
            result(first);
            commit();
            result(second);
        }
    }

    @Test
    default void cacheLogRetriesAndIsolatesSourcesAndCompetingConsumers() throws Exception {
        var name = UUID.randomUUID().toString();
        var calls = new AtomicInteger();
        var first = log(name, () -> {
            calls.incrementAndGet();
            return completedFuture(null);
        });
        var other = log(name + "-other", () -> fail("wrong partition"));
        begin();
        result(first.initialize(session()));
        commit();
        begin();
        result(other.initialize(session()));
        commit();
        begin();
        result(first.recordAll(session()));
        rollback();
        begin();
        assertEquals(0, result(first.flush(session())));
        result(first.recordAll(session()));
        result(first.recordAll(session()));
        commit();
        begin();
        var failing = log(name, () -> CompletableFuture.failedFuture(new IllegalStateException("offline")));
        var error = assertThrows(ExecutionException.class, () -> result(failing.flush(session())));
        assertEquals("offline", error.getCause().getMessage());
        rollback();
        begin();
        assertEquals(0, result(other.flush(session())));
        assertEquals(1, result(first.flush(session())));
        commit();
        begin();
        assertEquals(1, result(first.flush(session())));
        var peer = peer();
        try (var ignored = peer.close()) {
            assertEquals(0, result(log(name, () -> fail("already claimed")).flush(peer.connection())));
        }
        rollback();
        begin();
        assertEquals(1, result(first.flush(session())));
        commit();
        begin();
        assertEquals(0, result(first.flush(session())));
        commit();
        assertEquals(3, calls.get());
    }

    @Test
    default void cacheLogKeepsMarkersAfterCancellationOrListenerFailure() throws Exception {
        var log = log(UUID.randomUUID().toString(), () -> completedFuture(null));
        begin();
        result(log.initialize(session()));
        commit();
        begin();
        var cancelled = new AtomicBoolean();
        assertEquals(0, result(log.recordChanges(session(), cancelled::get, collect -> {
            cancelled.set(true);
            return completedFuture(0);
        })));
        var failure = new IllegalStateException("listener failed");
        var failed = log.recordChanges(session(), () -> false, collect -> {
            collect.accept(DatabaseItemProps.ID.unwrap(), 41L);
            return CompletableFuture.failedFuture(failure);
        });
        assertSame(failure, assertThrows(ExecutionException.class, () -> result(failed)).getCause());
        // If the caller recovers and commits, neither incomplete command may lose its marker.
        commit();
        begin();
        assertEquals(1, result(log.flush(session())));
        assertEquals(1, result(log.flush(session())));
        assertEquals(0, result(log.flush(session())));
        commit();
    }

    @Test
    default void cacheLogRemovesOnlyTheNoOpMarkerAndKeepsIncompleteChanges() throws Exception {
        var log = log(UUID.randomUUID().toString(), () -> completedFuture(null));
        begin();
        result(log.initialize(session()));
        commit();
        begin();
        assertEquals(1, result(log.recordChanges(session(), () -> false, collect -> completedFuture(1))));
        var sql = "select id, entity_type from " + ReactiveTransactionCacheOperator.TABLE_NAME + " where data_source = ?";
        var query = session().renderSql(sql, List.of(sql.length()), 1);
        var args = List.<Object> of(log.getDataSource());
        var firstId = result(session().select(query, args)).rows().getFirst().get(0);

        assertEquals(0, result(log.recordChanges(session(), () -> false, collect -> completedFuture(0))));
        var remaining = result(session().select(query, args)).rows();
        assertEquals(1, remaining.size());
        assertEquals(firstId, remaining.getFirst().get(0));

        // An invalid association key must not leave a partially encoded set of precise keys.
        assertEquals(1, result(log.recordChanges(session(), () -> false, collect -> {
            collect.accept(DatabaseItemProps.ID.unwrap(), 41L);
            collect.accept(DatabaseItemProps.CHILDREN.unwrap(), "invalid");
            return completedFuture(1);
        })));
        var markers = result(session().select(query, args)).rows();
        assertEquals(2, markers.size());
        markers.forEach(row -> assertNull(row.get(1)));
        rollback();
    }
}
