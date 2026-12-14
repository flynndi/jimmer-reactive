package io.github.flynndi.jimmer.reactive.impl;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.*;

class SingleInsertTest implements ReactiveConnection {

    private final CompletableFuture<Object> key = new CompletableFuture<>();
    private final CompletableFuture<ReactiveResultSet> read = new CompletableFuture<>();
    private final SysUser input = SysUserDraft.$.produce(d -> d.setAccount("user"));
    private int updates, keys, probes, releases, count;
    private final ReactiveJSqlClient client = ReactiveJSqlClient.newBuilder().setDialect(new MySqlDialect())
            .setEntityManager(new EntityManager(SysUser.class))
            .setConnectionManager(ReactiveConnectionManager.of(() -> completedFuture(this), c -> {
                releases++;
                return completedFuture(null);
            })).build();

    @ParameterizedTest
    @ValueSource(ints = { 0, 2, -1 })
    void requiresExactlyOneInsertedRowForAssignedIds(int value) {
        count = value;
        var explicit = SysUserDraft.$.produce(input, d -> d.setId(41L));
        var result = client.saveCommand(explicit).setMode(INSERT_ONLY).execute().toCompletableFuture();
        assertInstanceOf(ExecutionException.class, result.exceptionNow());
        assertEquals(1, updates);
        assertEquals(0, keys);
    }

    @Test
    void completesOnlyAfterReceivingAnExactId() {
        var result = client.saveCommand(input).setMode(INSERT_ONLY).execute().toCompletableFuture();
        assertFalse(result.isDone());
        assertEquals(0, releases);
        key.complete(BigInteger.valueOf(Long.MAX_VALUE));
        assertEquals(Long.MAX_VALUE, result.resultNow().getModifiedEntity().id());
        assertFalse(ImmutableObjects.isLoaded(input, SysUserProps.ID));
        assertEquals(0, probes);
        assertEquals(1, releases);
    }

    @Test
    void rejectsLossyAndMissingKeys() {
        var prop = SysUserProps.ID.unwrap();
        for (var value : new Object[] { null, BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE),
                new BigDecimal("41.5"), 41.0, "41" })
            assertThrows(ExecutionException.class, () -> StatementExecution.generatedId(prop, value));
        assertEquals(41L, StatementExecution.generatedId(prop, new BigDecimal("41.00")));
    }

    @Test
    void cancellationDrainsTheWriteAndPreventsReadBack() {
        var result = client.saveCommand(input).setMode(INSERT_ONLY).execute(SysUserFetcher.$.description())
                .toCompletableFuture();
        assertTrue(result.cancel(false));
        assertEquals(0, releases);
        key.complete(41L);
        assertEquals(1, releases);
        assertEquals(0, probes);
    }

    @Test
    void doesNotReplayTheWriteWhenProjectionFails() {
        var result = client.saveCommand(input).setMode(INSERT_ONLY).execute(SysUserFetcher.$.description())
                .toCompletableFuture();
        key.complete(41);
        assertEquals(1, probes);
        assertEquals(0, releases);
        var failure = new IllegalStateException("read failed");
        read.completeExceptionally(failure);
        assertSame(failure, result.exceptionNow());
        assertEquals(1, keys);
        assertEquals(1, releases);
    }

    public boolean isTransactionActive() {
        return false;
    }

    public boolean supportsGeneratedKeys() {
        return true;
    }

    public CompletionStage<Object> insertReturningKey(String sql, List<Object> args, String column) {
        assertEquals("ID", column);
        assertFalse(sql.contains("returning"));
        keys++;
        return key;
    }

    public CompletionStage<Integer> update(String sql, List<Object> args) {
        assertEquals(List.of(41L, "user"), args);
        updates++;
        return completedFuture(count);
    }

    public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
        assertEquals(List.of(41L), args);
        probes++;
        return read;
    }
}
