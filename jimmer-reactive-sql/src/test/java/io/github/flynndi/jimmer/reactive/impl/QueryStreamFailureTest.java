package io.github.flynndi.jimmer.reactive.impl;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;

import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;

class QueryStreamFailureTest extends QueryStreamTestSupport {

    private final List<ReactiveExceptionTranslator.Args> translations = new ArrayList<>();

    private void start() throws Exception {
        var client = builder().setSqlLoggingEnabled(true)
                .setExecutorContextPrefixes(List.of(getClass().getName()))
                .addExceptionTranslator(new ReactiveExceptionTranslator<IllegalStateException>() {
                    @Override
                    public Exception translate(IllegalStateException error, Args args) {
                        translations.add(args);
                        return new IllegalArgumentException("translated", error);
                    }
                }).build();
        query(client, Integer.MAX_VALUE).stream(1).subscribe(sink);
        sink.request(2);
    }

    @Test
    void translatesSecondBatchFailureOnceWithRenderedSqlAndBindings() throws Exception {
        start();
        driver.emit(1);
        assertEquals(List.of(1L, 1L), driver.requests);
        var error = new IllegalStateException("second batch");
        driver.rows.onError(error);
        assertTrue(translations.isEmpty());
        driver.closed.complete(null);
        assertEquals(0, sink.terminals());
        released.complete(null);
        assertEquals(List.of("subscribe", "request 2", "next", "error"), sink.events());
        assertSame(error, sink.failure().getCause());
        assertEquals(1, translations.size());
        var args = translations.getFirst();
        assertTrue(driver.sql.contains("$1"));
        assertEquals(driver.sql, args.sql());
        assertEquals(List.of(7L), args.variables());
        assertEquals(driver.variables, args.variables());
        assertEquals(ExecutionPurpose.QUERY, args.purpose());
        assertEquals(getClass().getName(), args.ctx().getPrimaryElement().getClassName());
    }

    @Test
    void invalidDemandDuringAcquisitionRetainsTheReleaseFailure() throws Exception {
        var pending = new CompletableFuture<Driver>();
        acquisition = pending;
        start();
        sink.request(0);
        pending.complete(driver);
        var failure = new IllegalStateException("release");
        released.completeExceptionally(failure);
        assertNull(driver.sql);
        assertInstanceOf(IllegalArgumentException.class, sink.failure());
        assertArrayEquals(new Throwable[] { failure }, sink.failure().getSuppressed());
        assertTrue(translations.isEmpty());
    }

    @Test
    void cancellationDoesNotTranslateOrSignalACleanupFailure() throws Exception {
        start();
        sink.cancel();
        driver.closed.completeExceptionally(new IllegalStateException("close"));
        released.complete(null);
        assertEquals(List.of("acquire", "release"), events);
        assertEquals(0, sink.terminals());
        assertTrue(translations.isEmpty());
    }

    @Test
    void driverCancellationIsReportedUntranslated() throws Exception {
        start();
        var error = new CancellationException();
        driver.rows.onError(error);
        driver.closed.completeExceptionally(error);
        released.complete(null);
        assertSame(error, sink.failure());
        assertTrue(translations.isEmpty());
    }
}
