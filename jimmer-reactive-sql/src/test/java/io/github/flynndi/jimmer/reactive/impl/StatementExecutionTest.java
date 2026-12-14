package io.github.flynndi.jimmer.reactive.impl;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.runtime.ParameterMarkers;

class StatementExecutionTest {

    @Test
    void generatedKeyUsesRenderedSqlAndDrainsTheDriverAfterCancellation() {
        var pending = new CompletableFuture<Object>();
        var cancelled = new AtomicBoolean();
        var connection = new ReactiveConnection() {
            public boolean isTransactionActive() {
                return false;
            }

            public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
                return fail("Unexpected query");
            }

            public String renderSql(String sql, List<Integer> positions, int count) {
                return ParameterMarkers.POSTGRES.render(sql, positions, count);
            }

            public CompletionStage<Object> insertReturningKey(String sql, List<Object> args, String column) {
                assertEquals("insert into t(name) values ($1)", sql);
                assertEquals(List.of("book"), args);
                assertEquals("book_id", column);
                return pending;
            }
        };
        var execution = new StatementExecution(connection, ReactiveExecutor.DEFAULT, cancelled::get, null, null);
        assertThrows(IllegalStateException.class, () -> execution.checkTransaction(true));
        String sql = "insert into t(name) values (?)";
        var positions = List.of(sql.indexOf('?') + 1);
        var result = execution.insertReturningKey(sql, positions, List.of("book"), "book_id").toCompletableFuture();
        cancelled.set(true);
        assertFalse(result.isDone());
        pending.complete(42L);
        assertInstanceOf(CancellationException.class, result.exceptionNow());
        assertThrows(CancellationException.class,
                () -> execution.insertReturningKey(sql, positions, List.of("book"), "book_id"));
    }
}
