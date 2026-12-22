package io.github.flynndi.jimmer.reactive;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;

class ReactiveExecutorTest {

    private final StubConnection connection = new StubConnection();

    @Test
    void streamingDoesNotBypassTheExecutorOrFallBackToSelect() {
        var sink = new ManualSubscriber<ReactiveResultSet.Row>();
        var closed = new CompletableFuture<Void>();
        var driver = new StubConnection() {
            @Override
            public CompletionStage<Void> stream(String sql, List<Object> args, int batchSize,
                    Flow.Subscriber<? super ReactiveResultSet.Row> subscriber) {
                assertEquals("select $1, $2", sql);
                assertEquals(Arrays.asList(7, null), args);
                assertEquals(8, batchSize);
                assertSame(sink, subscriber);
                return closed;
            }
        };
        var args = List.<Object> of(7, new DbLiteral.DbNull(String.class));
        var sql = "select $1, $2";
        var executor = ReactiveExecutor.DEFAULT;
        assertSame(closed, executor.stream(driver, sql, args, 8, sink));
        assertInstanceOf(UnsupportedOperationException.class,
                executor.stream(connection, sql, args, 8, sink).toCompletableFuture().exceptionNow());
        ReactiveExecutor legacy = executor::select;
        assertInstanceOf(UnsupportedOperationException.class,
                legacy.stream(driver, sql, args, 8, sink).toCompletableFuture().exceptionNow());
    }

    @Test
    void bindsInOrderOnTheSuppliedConnectionAndWaitsForRows() {
        var pending = new CompletableFuture<ReactiveResultSet>();
        var typedNull = new DbLiteral.DbNull(String.class);
        var args = Arrays.<Object> asList(7L, typedNull, null, "book");
        String sql = "select $1, $2::text, $3::int, $4";
        connection.onSelect = (actual, statement, bindings) -> {
            assertSame(connection, actual);
            assertEquals(sql, statement);
            assertEquals(Arrays.asList(7L, null, null, "book"), bindings);
            return pending;
        };

        var result = ReactiveExecutor.DEFAULT.select(connection, sql, args).toCompletableFuture();
        assertSame(typedNull, args.get(1));
        assertFalse(result.isDone());
        pending.complete(new ReactiveResultSet(List.of()));
        assertTrue(result.resultNow().rows().isEmpty());
    }

    @Test
    void batchBindsNullsAndReportsSynchronousDriverErrorsThroughTheStage() {
        var failure = new IllegalStateException("batch failed");
        var driver = new StubConnection() {
            @Override
            public CompletionStage<List<ReactiveResultSet>> selectBatch(
                    String sql, List<List<Object>> rows) {
                assertEquals(List.of(Arrays.asList(7L, null)), rows);
                throw failure;
            }
        };
        var result = ReactiveExecutor.DEFAULT.selectBatch(driver, "insert",
                List.of(List.of(7L, new DbLiteral.DbNull(String.class))));
        assertSame(failure, result.toCompletableFuture().exceptionNow());
    }

    @Test
    void generatedKeysFailWithoutAnUpdateOrSelectFallback() {
        var unsupported = ReactiveExecutor.DEFAULT.insertReturningKey(connection, "insert", List.of(), "id");
        assertInstanceOf(UnsupportedOperationException.class, unsupported.toCompletableFuture().exceptionNow());

        var failure = new IllegalStateException("insert failed");
        var driver = new StubConnection() {
            @Override
            public CompletionStage<Object> insertReturningKey(String sql, List<Object> args, String column) {
                assertNull(args.getFirst());
                throw failure;
            }
        };
        var result = ReactiveExecutor.DEFAULT.insertReturningKey(driver, "insert",
                List.of(new DbLiteral.DbNull(String.class)), "id");
        assertSame(failure, result.toCompletableFuture().exceptionNow());
    }

    @Test
    void exposesReadOnlyRowsWithNullableColumns() {
        var rows = new ArrayList<ReactiveResultSet.Row>();
        rows.add(Arrays.asList(1L, null)::get);
        var result = new ReactiveResultSet(rows);
        rows.clear();

        assertEquals(1L, result.rows().getFirst().get(0));
        assertNull(result.rows().getFirst().get(1));
        assertThrows(UnsupportedOperationException.class, () -> result.rows().clear());
    }

    @Test
    void decoratorObservesTheDriverFailureOnTheSameConnection() {
        var failure = new IllegalStateException("query failed");
        var observed = new ArrayList<Throwable>();
        connection.onSelect = (c, sql, args) -> CompletableFuture.failedFuture(failure);
        ReactiveExecutor executor = (c, sql, args) -> ReactiveExecutor.DEFAULT.select(c, sql, args)
                .whenComplete((rows, error) -> observed.add(error));

        var result = executor.select(connection, "select 1", List.of());
        assertSame(failure, result.toCompletableFuture().exceptionNow());
        assertEquals(List.of(failure), observed);
    }

    @Test
    void reportsDriverFailuresThroughTheStage() {
        var failure = new IllegalStateException("driver failed");
        connection.onSelect = (c, sql, args) -> {
            throw failure;
        };
        var result = ReactiveExecutor.DEFAULT.select(connection, "select 1", List.of());
        assertSame(failure, result.toCompletableFuture().exceptionNow());
    }
}
