package io.github.flynndi.jimmer.reactive.spring.client;

import static io.github.flynndi.jimmer.reactive.spring.SpringPostgresTestSupport.await;
import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.babyfish.jimmer.sql.event.TriggerType;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.junit.jupiter.api.Test;
import org.springframework.core.NestedExceptionUtils;

import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.support.ProbeConnectionFactory;
import io.github.flynndi.jimmer.reactive.spring.support.RecordingConnection;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

class ReactorClientTest {

    private final RecordingConnection connection = new RecordingConnection();
    private final ReactorJSqlClient sql = ReactorJSqlClient.create(
            new ProbeConnectionFactory(), connection.builder(SysUser.class).build());

    @Test
    void executesTheCallbackOncePerSubscriptionAndReportsFailuresAsSignals() {
        var calls = new AtomicInteger();
        var read = sql.execute(client -> CompletableFuture.completedFuture(calls.incrementAndGet()));
        assertEquals(0, calls.get());
        StepVerifier.create(read).expectNext(1).verifyComplete();
        StepVerifier.create(read).expectNext(2).verifyComplete();

        var error = new IllegalArgumentException("callback");
        StepVerifier.create(sql.execute(client -> {
            throw error;
        })).expectErrorMatches(ex -> ex == error).verify();
        StepVerifier.create(sql.execute(client -> CompletableFuture.failedFuture(error)))
                .expectErrorMatches(ex -> ex == error).verify();
        StepVerifier.create(sql.execute(client -> null)).expectError(NullPointerException.class).verify();
        StepVerifier.create(sql.execute(client -> CompletableFuture.completedFuture(null))).verifyComplete();
        assertEquals(0, connection.borrows);
    }

    @Test
    @SuppressWarnings("deprecation")
    void exposesTheConfiguredFiltersTriggersCachesAndBinLog() {
        var core = connection.builder(SysUser.class).setTriggerType(TriggerType.BOTH).build();
        var client = ReactorJSqlClient.create(new ProbeConnectionFactory(), core);
        assertSame(client, client.filters(config -> {
        }));
        assertSame(core.getFilters(), client.getFilters());
        assertSame(core.getTriggerType(), client.getTriggerType());
        assertSame(core.getTriggers(), client.getTriggers());
        assertSame(core.getTriggers(true), client.getTriggers(true));
        assertSame(core.getBinLog(), client.getBinLog());
        assertSame(core.getCaches(), client.getCaches());
        assertEquals(0, connection.borrows);
    }

    @Test
    void entityLocksSurviveBindingAndLimitZeroDoesNotAcquireAConnection() {
        var t = SysUserTable.$;
        StepVerifier.create(sql.createQuery(t).select(t.id()).limit(0).execute())
                .assertNext(rows -> assertTrue(rows.isEmpty())).verifyComplete();
        var fields = SysUserFetcher.$.description();
        connection.reply(1L, "locked");
        connection.reply(1L, "ordinary");
        var operation = sql.withConnection(connection, bound -> {
            var entities = bound.getEntities();
            var locked = entities.forUpdate();
            assertSame(locked, locked.forUpdate());
            return locked.findById(fields, 1L).flatMap(row -> entities.findById(fields, row.id()));
        });
        StepVerifier.create(operation.map(SysUser::description)).expectNext("ordinary").verifyComplete();
        assertTrue(connection.statements.getFirst().contains("for update"));
        assertFalse(connection.statements.getLast().contains("for update"));
        assertEquals(0, connection.borrows);
    }

    @Test
    void streamsWaitForDemandAndRejectInvalidBatchesBeforeBorrowing() {
        var factory = new ProbeConnectionFactory();
        var client = ReactorJSqlClient.create(factory, connection.builder(SysUser.class).build());
        var t = SysUserTable.$;
        var query = client.createQuery(t).select(t.id());
        var rows = query.stream();
        assertEquals(0, factory.borrows);
        StepVerifier.create(rows, 0).thenCancel().verify();
        StepVerifier.create(query.stream(0)).expectError(IllegalArgumentException.class).verify();
        StepVerifier.create(query.limit(0).stream(1)).verifyComplete();
        assertEquals(0, factory.borrows);
        StepVerifier.create(rows, 0).thenRequest(1)
                .expectErrorSatisfies(error -> assertSame(factory.failure, NestedExceptionUtils.getMostSpecificCause(error)))
                .verify();
        assertEquals(1, factory.borrows);
        assertEquals(0, connection.borrows);
    }

    @Test
    void emptyBatchesDoNotBorrowEvenInStrictMode() {
        var client = PostgresTestSupport.client(new ProbeConnectionFactory(), true);
        var save = client.getEntities().saveEntities(List.<SysUser> of(), INSERT_ONLY, APPEND);
        assertTrue(await(save).getItems().isEmpty());
        assertTrue(await(save).getItems().isEmpty());
        assertTrue(await(client.findByIds(SysUser.class, List.of())).isEmpty());
        assertEquals(0, await(client.deleteByIds(SysUser.class, List.of())).getTotalAffectedRowCount());
    }

    @Test
    void preparedOperationsCannotEscapeTheExplicitCallbackEvenWithLimitZero() {
        var query = new AtomicReference<Mono<?>>();
        var stream = new AtomicReference<Flux<Long>>();
        var save = new AtomicReference<Mono<?>>();
        var t = SysUserTable.$;
        StepVerifier.create(sql.withConnection(connection, bound -> {
            var ids = bound.createQuery(t).select(t.id()).limit(0);
            query.set(ids.execute());
            stream.set(ids.stream());
            save.set(bound.saveCommand(PostgresTestSupport.user(1L)).execute());
            return Mono.empty();
        })).verifyComplete();
        StepVerifier.create(query.get()).expectError(IllegalStateException.class).verify();
        StepVerifier.create(stream.get()).expectError(IllegalStateException.class).verify();
        StepVerifier.create(save.get()).expectError(IllegalStateException.class).verify();
        assertTrue(connection.statements.isEmpty());
    }
}
