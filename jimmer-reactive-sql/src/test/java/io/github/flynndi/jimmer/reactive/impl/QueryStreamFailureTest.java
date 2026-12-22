package io.github.flynndi.jimmer.reactive.impl;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;

import org.babyfish.jimmer.sql.model.provider.ResolverNode;
import org.babyfish.jimmer.sql.model.provider.ResolverNodeFetcher;
import org.babyfish.jimmer.sql.model.provider.ResolverNodeTable;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;

class QueryStreamFailureTest extends QueryStreamTestSupport {

    private final List<ReactiveExceptionTranslator.Args> translations = new ArrayList<>();

    private ReactiveJSqlClient translated(ReactiveJSqlClient.Builder builder) {
        return builder.setSqlLoggingEnabled(true)
                .setExecutorContextPrefixes(List.of(getClass().getName()))
                .addExceptionTranslator(new ReactiveExceptionTranslator<IllegalStateException>() {
                    @Override
                    public Exception translate(IllegalStateException error, Args args) {
                        translations.add(args);
                        return new IllegalArgumentException("translated", error);
                    }
                }).build();
    }

    private void start() throws Exception {
        query(translated(builder()), Integer.MAX_VALUE).stream(1).subscribe(sink);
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

    private ManualSubscriber<ResolverNode> requestParent() throws Exception {
        var client = translated(builder(ResolverNode.class));
        var node = ResolverNodeTable.$;
        var fields = ResolverNodeFetcher.$.parent(ResolverNodeFetcher.$.name());
        var nodes = new ManualSubscriber<ResolverNode>();
        client.createQuery(node).where(node.id().gt(7L)).select(node.fetch(fields)).stream(1).subscribe(nodes);
        nodes.request(2);
        ReactiveResultSet.Row row = i -> i == 0 ? 8L : 5L;
        driver.rows.onNext(row);
        assertNotNull(driver.lookupSql);
        return nodes;
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void translatesTheFailingStatementWhenReadingParents(boolean lookupFails) throws Exception {
        var error = new IllegalStateException("read failed");
        driver.lookup = lookupFails ? CompletableFuture.failedFuture(error)
                : CompletableFuture.completedFuture(new ReactiveResultSet(List.of(i -> i == 0 ? 5L : "parent")));
        var nodes = requestParent();
        if (!lookupFails) {
            assertEquals(1, nodes.itemCount());
            driver.rows.onError(error);
        }
        driver.closed.complete(null);
        released.complete(null);
        assertSame(error, nodes.failure().getCause());
        assertEquals(1, translations.size());
        var args = translations.getFirst();
        assertEquals(lookupFails ? ExecutionPurpose.LOAD : ExecutionPurpose.QUERY, args.purpose());
        assertEquals(List.of(lookupFails ? 5L : 7L), args.variables());
        assertEquals(lookupFails ? driver.lookupSql : driver.sql, args.sql());
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void rootFailureWhileReadingParentsKeepsRootSqlAndCleanupError(boolean lookupFails) throws Exception {
        var lookup = new CompletableFuture<ReactiveResultSet>();
        driver.lookup = lookup;
        var nodes = requestParent();
        var root = new IllegalStateException("root read");
        var close = new IllegalStateException("close");
        driver.rows.onError(root);
        driver.closed.completeExceptionally(close);
        assertTrue(translations.isEmpty());
        if (lookupFails)
            lookup.completeExceptionally(new IllegalStateException("late lookup"));
        else
            lookup.complete(new ReactiveResultSet(List.of(i -> i == 0 ? 5L : "parent")));
        released.complete(null);
        assertSame(root, nodes.failure().getCause());
        assertArrayEquals(new Throwable[] { close }, root.getSuppressed());
        assertEquals(1, translations.size());
        var args = translations.getFirst();
        assertEquals(ExecutionPurpose.QUERY, args.purpose());
        assertEquals(driver.sql, args.sql());
        assertEquals(List.of(7L), args.variables());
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
