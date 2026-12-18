package io.github.flynndi.jimmer.reactive.spring.client;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand;
import io.github.flynndi.jimmer.reactive.spring.support.RecordingConnection;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.util.context.Context;

class SubscriptionScopeTest {
    private final RecordingConnection pool = new RecordingConnection();
    private final ReactiveJSqlClient client = pool.builder(SysUser.class).build();
    private final RecordingConnection first = new RecordingConnection();
    private final RecordingConnection second = new RecordingConnection();

    private <R> Mono<R> scoped(Function<ReactiveJSqlClient, CompletionStage<R>> operation) {
        return Mono.deferContextual(ctx -> Mono.fromCompletionStage(
                client.withConnection(ctx.get(ReactiveConnection.class), operation)));
    }

    private static <R> void verify(Mono<R> operation, ReactiveConnection connection, R expected) {
        StepVerifier.create(operation.contextWrite(Context.of(ReactiveConnection.class, connection)))
                .expectNext(expected).verifyComplete();
    }

    @Test
    void preparedQueryKeepsItsOwnerWhileAQueryFactoryUsesEachSubscription() {
        var users = SysUserTable.$;
        var prepared = client.createQuery(users).select(users.id());
        var original = scoped(ignored -> prepared.execute());
        var deferred = scoped(bound -> bound.createQuery(users).select(users.id()).execute());
        assertEquals(0, pool.borrows);
        verify(scoped(ignored -> prepared.limit(0).execute()), first, List.of());
        assertEquals(0, pool.borrows);

        pool.reply(10L);
        pool.reply(11L);
        verify(original, first, List.of(10L));
        verify(original, second, List.of(11L));
        assertTrue(first.statements.isEmpty());
        assertTrue(second.statements.isEmpty());

        first.reply(1L);
        second.reply(2L);
        verify(deferred, first, List.of(1L));
        verify(deferred, second, List.of(2L));
        assertEquals(2, pool.borrows);
        assertEquals(2, pool.releases);
    }

    @Test
    void saveCommandMustAlsoBeCreatedOnTheBoundClient() {
        var entity = SysUserDraft.$.produce(draft -> draft.setDescription("root"));
        var prepared = client.saveCommand(entity).setMode(SaveMode.INSERT_ONLY);
        var original = scoped(ignored -> prepared.execute()).map(result -> result.getModifiedEntity().id());
        var deferred = scoped(bound -> bound.saveCommand(entity).setMode(SaveMode.INSERT_ONLY).execute())
                .map(result -> result.getModifiedEntity().id());
        assertEquals(0, pool.borrows);
        pool.reply(10L);
        verify(original, first, 10L);
        assertTrue(first.statements.isEmpty());

        first.reply(1L);
        second.reply(2L);
        verify(deferred, first, 1L);
        verify(deferred, second, 2L);
        assertEquals(List.of(List.of("root")), first.bindings);
        assertEquals(first.bindings, second.bindings);
        assertTrue(first.statements.getFirst().startsWith("insert into "));
        assertEquals(1, pool.borrows);
        assertEquals(1, pool.releases);
    }

    @Test
    void callbackFailureExpiresItsCommandButLeavesTheCallersConnectionUsable() {
        var leaked = new AtomicReference<ReactiveSimpleEntitySaveCommand<SysUser>>();
        var failure = new IllegalArgumentException("callback");
        var failed = scoped(bound -> {
            var entity = SysUserDraft.$.produce(draft -> draft.setDescription("expired"));
            leaked.set(bound.saveCommand(entity).setMode(SaveMode.INSERT_ONLY));
            throw failure;
        });
        StepVerifier.create(failed.contextWrite(Context.of(ReactiveConnection.class, first)))
                .expectErrorMatches(error -> error == failure).verify();
        StepVerifier.create(Mono.fromCompletionStage(leaked.get()::execute))
                .expectError(IllegalStateException.class).verify();
        assertTrue(first.statements.isEmpty());

        first.reply(3L);
        var users = SysUserTable.$;
        verify(scoped(bound -> bound.createQuery(users).select(users.id()).execute()), first, List.of(3L));
        assertEquals(0, pool.borrows);
        assertEquals(0, first.releases);
    }
}
