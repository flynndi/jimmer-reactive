package io.github.flynndi.jimmer.reactive.spring.client;

import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.support.ProbeConnectionFactory;
import io.github.flynndi.jimmer.reactive.spring.support.RecordingConnection;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.util.context.Context;

class ReactorConnectionScopeTest {

    private final RecordingConnection first = new RecordingConnection();
    private final RecordingConnection second = new RecordingConnection();
    private final ReactorJSqlClient sql = ReactorJSqlClient.create(
            new ProbeConnectionFactory(), first.builder(SysUser.class).build());

    @Test
    void nestedCallbackUsesItsOwnConnectionThenRestoresTheOuterScope() {
        var fields = SysUserFetcher.$.description();
        var operation = sql.withConnection(first, outer -> {
            var read = outer.findOneById(fields, 1L).map(SysUser::description);
            return read.flatMap(a -> outer.withConnection(second, inner -> inner.findOneById(fields, 1L))
                    .flatMap(b -> read.map(c -> a + b.description() + c)));
        });
        first.reply(1L, "a");
        second.reply(1L, "b");
        first.reply(1L, "c");
        StepVerifier.create(operation).expectNext("abc").verifyComplete();
        assertEquals(2, first.statements.size());
        assertEquals(1, second.statements.size());
        assertEquals(0, first.borrows + first.releases + second.borrows + second.releases);
    }

    @Test
    void coldEmptyAndFailedCallbacksExpireTheirCommands() {
        var leaked = new AtomicReference<ReactiveSimpleEntitySaveCommand<SysUser>>();
        var entity = PostgresTestSupport.user(1L);
        var work = sql.withConnection(first, bound -> bound.<Void> execute(client -> {
            leaked.set(client.saveCommand(entity));
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        }).then(Mono.deferContextual(ctx -> ctx.get("outcome"))));
        assertNull(leaked.get());
        StepVerifier.create(work.contextWrite(Context.of("outcome", Mono.empty()))).verifyComplete();
        var old = leaked.get();
        StepVerifier.create(Mono.fromCompletionStage(old::execute)).expectError(IllegalStateException.class).verify();
        var failure = new IllegalArgumentException("failed");
        StepVerifier.create(work.contextWrite(Context.of("outcome", Mono.error(failure))))
                .expectErrorMatches(ex -> ex == failure).verify();
        assertNotSame(old, leaked.get());
        StepVerifier.create(Mono.fromCompletionStage(leaked.get()::execute)).expectError(IllegalStateException.class).verify();
        assertTrue(first.statements.isEmpty());
    }

    @Test
    void strictWritesRejectUnverifiableConnectionsWithoutDisablingReads() {
        var client = ReactorJSqlClient.create(new ProbeConnectionFactory(),
                first.builder(SysUser.class).setMutationTransactionRequired(true).build());
        first.transaction = true;
        first.reply(1L, "open");
        var fields = SysUserFetcher.$.description();
        StepVerifier.create(client.withConnection(first, bound -> bound.findById(fields, 1L)))
                .assertNext(user -> assertEquals("open", user.description())).verifyComplete();
        StepVerifier.create(client.withConnection(first, bound -> bound.save(PostgresTestSupport.user(1L))))
                .expectError(IllegalStateException.class).verify();
        StepVerifier.create(sql.withConnection(first, bound -> bound.saveCommand(PostgresTestSupport.user(2L))
                .setTransactionRequired(true).execute()))
                .expectError(IllegalStateException.class).verify();
        assertEquals(1, first.statements.size());
    }

    @Test
    void cancellationClosesTheCallbackButLeavesTheConnectionWithItsOwner() {
        var cancelled = new AtomicBoolean();
        var leaked = new AtomicReference<Mono<SysUser>>();
        var fields = SysUserFetcher.$.description();
        var pending = sql.withConnection(first, bound -> {
            leaked.set(bound.findById(fields, 1L));
            return Mono.never().doOnCancel(() -> cancelled.set(true));
        }).toFuture();
        assertTrue(pending.cancel(false));
        assertTrue(cancelled.get());
        StepVerifier.create(leaked.get()).expectError(IllegalStateException.class).verify();
        first.reply(1L, "still open");
        StepVerifier.create(sql.withConnection(first, bound -> bound.findById(fields, 1L)))
                .assertNext(row -> assertEquals("still open", row.description())).verifyComplete();
        assertEquals(0, first.releases);
    }
}
