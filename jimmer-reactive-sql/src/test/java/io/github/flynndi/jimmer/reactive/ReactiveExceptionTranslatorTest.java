package io.github.flynndi.jimmer.reactive;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.model.hr.Department;
import org.babyfish.jimmer.sql.model.hr.Employee;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;

class ReactiveExceptionTranslatorTest {

    @Test
    void mostSpecificMatchAndCyclesAreLocalToEachTranslation() {
        var calls = new ArrayList<String>();
        var a = new ReactiveExceptionTranslator<NumberFormatException>() {
            public Exception translate(NumberFormatException e, Args args) {
                calls.add("A");
                return new IllegalStateException("B");
            }
        };
        var b = new ReactiveExceptionTranslator<IllegalStateException>() {
            public Exception translate(IllegalStateException e, Args args) {
                calls.add("B");
                return new NumberFormatException("A");
            }
        };
        var fallback = new ReactiveExceptionTranslator<IllegalArgumentException>() {
            public Exception translate(IllegalArgumentException e, Args args) {
                calls.add("fallback");
                return null;
            }
        };
        var chain = ReactiveExceptionTranslator.of(List.of(fallback, a, b));
        for (int i = 0; i < 2; i++) {
            assertEquals("A", chain.translate(new NumberFormatException(), null).getMessage());
        }
        var original = new IllegalArgumentException();
        assertSame(original, chain.translate(original, null));
        assertEquals(List.of("A", "B", "A", "B", "fallback"), calls);
        assertThrows(IllegalArgumentException.class, () -> ReactiveExceptionTranslator.of(List.of(
                new ReactiveExceptionTranslator<RuntimeException>() {
                    public Exception translate(RuntimeException e, Args args) {
                        return e;
                    }
                })));
    }

    @Test
    void translatesSynchronousFailureOnceAndIgnoresBothFormsOfCancellation() {
        var driver = new CompletableFuture<ReactiveResultSet>();
        var calls = new AtomicInteger();
        var attempts = new AtomicInteger();
        var failure = new IllegalArgumentException("driver");
        var connection = new StubConnection();
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Department.class, Employee.class))
                .setConnectionManager(ReactiveConnectionManager.of(
                        () -> CompletableFuture.completedFuture(connection),
                        ignored -> CompletableFuture.completedFuture(null)))
                .setExecutorContextPrefixes(List.of(getClass().getName()))
                .setExecutor((conn, sql, values) -> {
                    return switch (attempts.incrementAndGet()) {
                        case 1 -> throw failure;
                        case 2 -> driver;
                        default -> CompletableFuture.failedFuture(new CancellationException());
                    };
                })
                .addExceptionTranslator(new ReactiveExceptionTranslator<IllegalArgumentException>() {
                    public Exception translate(IllegalArgumentException e, Args args) {
                        calls.incrementAndGet();
                        assertSame(failure, e);
                        assertSame(ExecutionPurpose.LOAD, args.purpose());
                        assertEquals(ReactiveExceptionTranslatorTest.class.getName(),
                                args.ctx().getPrimaryElement().getClassName());
                        return new IllegalStateException("business");
                    }
                })
                .addExceptionTranslator(new ReactiveExceptionTranslator<CancellationException>() {
                    public Exception translate(CancellationException e, Args args) {
                        return fail("Cancellation was translated");
                    }
                })
                .build();
        var first = client.withConnection(connection, c -> c.findById(Department.class, 1L));
        var error = assertInstanceOf(IllegalStateException.class, first.toCompletableFuture().exceptionNow());
        assertSame(failure, error.getSuppressed()[0]);
        var cancelled = client.findById(Department.class, 2L).toCompletableFuture();
        assertTrue(cancelled.cancel(false));
        driver.completeExceptionally(failure);
        assertTrue(cancelled.isCancelled());
        assertEquals(1, calls.get());
        assertTrue(client.findById(Department.class, 3L).toCompletableFuture().isCancelled());
    }
}
