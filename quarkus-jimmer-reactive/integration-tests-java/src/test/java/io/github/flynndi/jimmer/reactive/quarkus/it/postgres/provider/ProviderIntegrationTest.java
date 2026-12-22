package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.provider;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.onContext;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.safeContext;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.meta.LogicalDeletedValueGenerator;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.babyfish.jimmer.sql.runtime.PropScalarProviderFactory;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.ArchivedEntryTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.GeneratedEntry;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.GeneratedEntryDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.GeneratedEntryFetcher;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.GeneratedEntryProps;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.GeneratedEntryTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.TrackedPgPool;
import io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(ProviderIntegrationTest.Profile.class)
class ProviderIntegrationTest {
    @Inject
    ReactiveJSqlClient defaults;
    @Inject
    @ReactiveDataSource("inventory")
    ReactiveJSqlClient inventory;
    @Inject
    Pool pool;
    @Inject
    @ReactiveDataSource("inventory")
    Pool inventoryPool;
    @Inject
    ReactiveCacheFlusher flusher;
    @Inject
    Profile.Evictions evictions;

    @Inject
    Vertx vertx;
    @Inject
    MutinyJSqlClient sql;
    @Inject
    TransactionTestSupport.Boundary boundary;

    @Inject
    Profile.Labels resolver;
    @Inject
    TrackedPgPool trace;

    @ParameterizedTest
    @ValueSource(ints = { 1, 2 })
    void cancellingTheOuterUniWaitsForTheLastResolverBatch(int batchSize) throws Exception {
        await(pool.query("create temporary table jr_generated_entry(id bigint primary key, name text not null)")
                .execute().toCompletionStage());
        var started = new CompletableFuture<Void>();
        var resume = new CompletableFuture<Void>();
        resolver.beforeLookup = () -> {
            started.complete(null);
            return resume;
        };
        try {
            await(pool.query("insert into pg_temp.jr_generated_entry values (1,'a')").execute().toCompletionStage());
            var entry = GeneratedEntryTable.$;
            var owner = safeContext(vertx);
            var delivered = new AtomicInteger();
            var rows = sql.createQuery(entry).select(entry.fetch(GeneratedEntryFetcher.$.label())).stream(batchSize)
                    .invoke(row -> delivered.incrementAndGet());
            int closes = trace.closeRequests.get();
            int statements = trace.statements.size();
            var result = await(onContext(owner, () -> Uni.createFrom().item(
                    boundary.run(() -> rows.collect().asList()).subscribeAsCompletionStage())));
            await(CompletableFuture.anyOf(started, result));
            assertTrue(started.isDone());
            await(onContext(owner, () -> {
                assertTrue(result.cancel(false));
                return Uni.createFrom().voidItem();
            }));
            await(trace.statementClosed);
            assertEquals(closes, trace.closeRequests.get(), "The resolver still owns the transaction connection");
            resume.complete(null);
            // The temporary table belongs to the only pool session. No deferred lookup may reach it.
            var count = await(pool.query("select count(*) from pg_temp.jr_generated_entry").execute().toCompletionStage());
            assertEquals(1L, count.iterator().next().getLong(0));
            assertEquals(closes + 1, trace.closeRequests.get());
            assertEquals(statements, trace.statements.size());
            assertEquals(0, delivered.get());
        } finally {
            resolver.beforeLookup = () -> CompletableFuture.completedFuture(null);
            resume.complete(null);
            await(pool.query("drop table pg_temp.jr_generated_entry").execute().toCompletionStage());
        }
    }

    @Test
    void namedResolverCanQueryDuringAMultiOnTheOnlyConnection() throws Exception {
        await(pool.query("create temporary table jr_generated_entry(id bigint primary key, name text not null)")
                .execute().toCompletionStage());
        try {
            await(pool.query("insert into pg_temp.jr_generated_entry values (1,'a'), (2,'b'), (3,'c')")
                    .execute().toCompletionStage());
            var entry = GeneratedEntryTable.$;
            var owner = safeContext(vertx);
            var labels = sql.createQuery(entry).orderBy(entry.id())
                    .select(entry.fetch(GeneratedEntryFetcher.$.label())).stream(2)
                    .invoke(row -> assertSame(owner, Vertx.currentContext())).map(GeneratedEntry::label);
            var values = onContext(owner,
                    () -> boundary.run(() -> labels.select().first(2).collect().asList().chain(first -> {
                        assertEquals(List.of("a#1", "b#2"), first);
                        return labels.collect().asList();
                    })));
            assertEquals(List.of("a#1", "b#2", "c#3"), await(values));
        } finally {
            await(pool.query("drop table pg_temp.jr_generated_entry").execute().toCompletionStage());
        }
    }

    @Test
    void providersAndCommittedInvalidationsFollowTheirOwnDataSource() throws Exception {
        exercise(pool, defaults, 101, "entry", false);
        assertEquals(0, await(flusher.flush().subscribeAsCompletionStage()));
        assertEquals(0, evictions.defaults.get());

        exercise(pool, defaults, 101, "entry", true);
        assertTrue(await(flusher.flush().subscribeAsCompletionStage()) > 0);
        assertEquals(1, evictions.defaults.get());

        exercise(inventoryPool, inventory, 202, "I:entry", true);
        await(evictions.retried);
        assertEquals(2, evictions.inventory.get());
        assertEquals(1, evictions.defaults.get());
    }

    private static void exercise(Pool pool, ReactiveJSqlClient client, long id, String storedName, boolean commit)
            throws Exception {
        var raw = await(pool.getConnection().toCompletionStage());
        try {
            var tx = await(raw.begin().toCompletionStage());
            await(raw.query(
                    "create temporary table jr_generated_entry(id bigint primary key, name text not null) on commit drop")
                    .execute()
                    .toCompletionStage());
            await(raw.query("create temporary table jr_archived_entry(id bigint primary key, deleted_millis bigint not null)")
                    .execute().toCompletionStage());
            await(raw.query("insert into pg_temp.jr_archived_entry values (1, 0)").execute().toCompletionStage());
            var model = GeneratedEntryDraft.$.produce(d -> d.setName("entry"));
            var row = await(client.withConnection(new VertxReactiveConnection(raw),
                    bound -> bound.saveCommand(model).setMode(SaveMode.INSERT_ONLY).execute().thenCompose(saved -> {
                        assertEquals(id, saved.getModifiedEntity().id());
                        var t = ArchivedEntryTable.$;
                        return bound.createDelete(t).where(t.id().eq(1L)).execute();
                    }).thenCompose(deleted -> {
                        assertEquals(1, deleted);
                        return bound.findById(GeneratedEntryFetcher.$.label(), id);
                    })));
            assertEquals("entry#" + id, row.label());
            var saved = await(raw.query("select name from pg_temp.jr_generated_entry").execute().toCompletionStage());
            assertEquals(storedName, saved.iterator().next().getString(0));
            var result = await(raw.query("select deleted_millis from pg_temp.jr_archived_entry").execute().toCompletionStage());
            assertEquals(73L, result.iterator().next().getLong(0));
            await((commit ? tx.commit() : tx.rollback()).toCompletionStage());
        } finally {
            await(raw.close().toCompletionStage());
        }
    }

    public static class Profile implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("quarkus.datasource.\"inventory\".db-kind", "postgresql",
                    "quarkus.datasource.\"inventory\".reactive.max-size", "1",
                    "quarkus.jimmer-reactive.<default>.default-schema", "pg_temp",
                    "quarkus.jimmer-reactive.\"inventory\".default-schema", "pg_temp",
                    "quarkus.jimmer-reactive.<default>.transaction-cache.enabled", "true",
                    "quarkus.jimmer-reactive.\"inventory\".transaction-cache.enabled", "true",
                    "quarkus.jimmer-reactive.<default>.transaction-cache.flush-interval", "1h",
                    "quarkus.jimmer-reactive.\"inventory\".transaction-cache.flush-interval", "100ms");
        }

        record EntryIds(long id) implements UserIdGenerator<Long> {
            @Override
            public Long generate(Class<?> type) {
                return id;
            }
        }

        record ArchiveClock(long value) implements LogicalDeletedValueGenerator<Long> {
            @Override
            public Long generate() {
                return value;
            }
        }

        @Produces
        @Named("entryIds")
        UserIdGenerator<Long> ids() {
            return new EntryIds(101);
        }

        @Produces
        @ReactiveDataSource("inventory")
        ReactiveUserIdGeneratorProvider inventoryIds() {
            return new ReactiveUserIdGeneratorProvider() {
                @Override
                public UserIdGenerator<?> get(String ref, ReactiveJSqlClient client) {
                    if (!ref.equals("entryIds"))
                        throw new IllegalArgumentException(ref);
                    return new EntryIds(202);
                }
            };
        }

        @Produces
        @Named("archiveClock")
        LogicalDeletedValueGenerator<Long> clock() {
            return new ArchiveClock(73L);
        }

        @Produces
        @Singleton
        TrackedPgPool trace() {
            return new TrackedPgPool();
        }

        @Produces
        @Singleton
        @Named("entryLabel")
        Labels labels() {
            return new Labels();
        }

        static final class Labels implements ReactiveTransientResolver<Long, String> {
            volatile Supplier<CompletionStage<Void>> beforeLookup = () -> CompletableFuture.completedFuture(null);

            @Override
            public CompletionStage<Map<Long, String>> resolve(Collection<Long> ids, ReactiveJSqlClient bound) {
                // The resolver can finish on a worker. Delivery still needs the transaction context.
                return beforeLookup.get().thenCompose(ignored -> bound.findByIds(GeneratedEntryFetcher.$.name(), ids))
                        .thenApplyAsync(entries -> entries.stream().collect(
                                Collectors.toMap(GeneratedEntry::id, e -> e.name() + "#" + e.id())));
            }
        }

        @Produces
        @ReactiveDataSource("inventory")
        PropScalarProviderFactory inventoryNames() {
            var names = new ScalarProvider<String, String>() {
                @Override
                public String toScalar(String value) {
                    return value.substring("I:".length());
                }

                @Override
                public String toSql(String value) {
                    return "I:" + value;
                }
            };
            return prop -> GeneratedEntryProps.NAME.unwrap().equals(prop) ? names : null;
        }

        static final class Evictions {
            final AtomicInteger defaults = new AtomicInteger();
            final AtomicInteger inventory = new AtomicInteger();
            final CompletableFuture<Void> retried = new CompletableFuture<>();
        }

        @Produces
        @Singleton
        Evictions evictions() {
            return new Evictions();
        }

        @Produces
        ReactiveCacheInvalidator defaultSink(Evictions evictions) {
            return () -> {
                evictions.defaults.incrementAndGet();
                return CompletableFuture.completedFuture(null);
            };
        }

        @Produces
        @ReactiveDataSource("inventory")
        ReactiveCacheInvalidator inventorySink(Evictions evictions) {
            return () -> {
                if (evictions.inventory.incrementAndGet() == 1) {
                    return CompletableFuture.failedFuture(new IllegalStateException("Simulated cache outage"));
                }
                evictions.retried.complete(null);
                return CompletableFuture.completedFuture(null);
            };
        }
    }
}
