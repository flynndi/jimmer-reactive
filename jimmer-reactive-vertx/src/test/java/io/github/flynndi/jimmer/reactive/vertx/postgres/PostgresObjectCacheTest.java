package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.*;
import java.util.concurrent.CompletableFuture;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.cache.CacheAbandonedCallback.Reason;
import org.babyfish.jimmer.sql.cache.FilterState;
import org.babyfish.jimmer.sql.cache.FilterStateAware;
import org.babyfish.jimmer.sql.cache.ParameterMaps;
import org.babyfish.jimmer.sql.dialect.DefaultDialect;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.filter.CacheableFilter;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.testing.TestCache;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.steam.Game;
import io.github.flynndi.jimmer.reactive.vertx.model.save.Store;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBook;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookFetcher;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookProps;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreFetcher;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreProps;

class PostgresObjectCacheTest extends PostgresSaveSupport {

    private final TestCache cache = new TestCache();

    private static ReactiveCacheFactory stores(TestCache region) {
        return new ReactiveCacheFactory() {
            @Override
            public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
                return type.getJavaClass() == Store.class ? region : null;
            }
        };
    }

    @BeforeEach
    void insertStores() throws Exception {
        await(observer.query("insert into store(name, website) values ('one', 'site'), ('two', null)").execute());
    }

    @Test
    void partialHitsKeepOrderAndDistinguishMissingRowsFromMissingColumns() throws Exception {
        var bindings = new ArrayList<List<Object>>();
        var client = clientBuilder(false).setCacheFactory(stores(cache)).setDialect(DefaultDialect.INSTANCE)
                .setExecutor((connection, sql, args) -> {
                    bindings.add(args);
                    return ReactiveExecutor.DEFAULT.select(connection, sql, args);
                }).build();
        var narrow = StoreFetcher.$.name();
        assertEquals("site", await(client.findById(Store.class, 101L)).website());
        var ids = List.of(101L, 102L, 102L, 103L);
        var rows = await(client.findByIds(narrow, ids));
        assertEquals(List.of("one", "two"), rows.stream().map(Store::name).toList());
        assertFalse(ImmutableObjects.isLoaded(rows.getFirst(), StoreProps.WEBSITE.unwrap()));
        assertEquals(List.of(102L, 103L), bindings.getLast());
        assertEquals(rows, await(client.findByIds(narrow, ids)));
        assertNull(await(client.findById(Store.class, 103L)));
        assertEquals(2, bindings.size());
        assertNull(await(client.findById(Store.class, 102L)).website());
        assertNull(await(client.findById(Store.class, 102L)).website());
        assertEquals(List.of(List.of(101L), List.of(102L, 103L), List.of(102L)), bindings);
    }

    @Test
    void cachedObjectDoesNotRetainAFilteredCollectionOrLeakOtherColumns() throws Exception {
        await(observer.query("insert into store_book(name, store_id) values ('visible', 101), ('hidden', 101)").execute());
        var books = new TestCache();
        var client = clientBuilder(false).setCacheFactory(new ReactiveCacheFactory() {
            @Override
            public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
                return type.getJavaClass() == Store.class ? cache : books;
            }

            @Override
            public ReactiveCache<?, ?> createAssociatedIdListCache(ImmutableProp prop) {
                return new TestCache();
            }
        }).addFilters(new Filter<StoreBookProps>() {
            @Override
            public void filter(FilterArgs<StoreBookProps> args) {
                args.where(args.getTable().name().ne("hidden"));
            }
        }).build();
        await(client.findById(Store.class, 101L));
        var fetcher = StoreFetcher.$.name().books(StoreBookFetcher.$.name());
        for (int i = 0; i < 2; i++) {
            var store = await(client.findById(fetcher, 101L));
            assertEquals(List.of("visible"), store.books().stream().map(StoreBook::name).toList());
            assertFalse(ImmutableObjects.isLoaded(store, StoreProps.WEBSITE.unwrap()));
        }
        assertEquals(3, statements.size());
        assertEquals(1, cache.writes);
        assertEquals(0, books.reads);
    }

    @Test
    void joinIfNoCacheUsesWarmReferenceAndObjectRegions() throws Exception {
        await(observer.query("insert into store_book(name, store_id) values ('book', 101)").execute());
        var books = new TestCache();
        var references = new TestCache();
        var client = clientBuilder(false).setCacheFactory(new ReactiveCacheFactory() {
            @Override
            public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
                return type.getJavaClass() == Store.class ? cache : books;
            }

            @Override
            public ReactiveCache<?, ?> createAssociatedIdCache(ImmutableProp prop) {
                return references;
            }
        }).build();
        var fields = StoreBookFetcher.$.name().store(ReferenceFetchType.JOIN_IF_NO_CACHE, StoreFetcher.$.name());
        await(client.findById(Store.class, 101L));
        assertEquals("one", await(client.findById(fields, 501L)).store().name());
        assertEquals(1, references.writes);
        statements.clear();
        var store = await(client.findById(fields, 501L)).store();
        assertEquals("one", store.name());
        assertFalse(ImmutableObjects.isLoaded(store, StoreProps.WEBSITE.unwrap()));
        assertTrue(statements.isEmpty(), statements::toString);
        assertEquals(2, cache.reads);
        assertEquals(2, references.reads);
        assertEquals(2, books.reads);
    }

    @Test
    void locksAndExplicitConnectionsBypassEvenAWarmRegion() throws Exception {
        var client = clientBuilder(false).setCacheFactory(stores(cache)).build();
        await(client.findById(Store.class, 101L));
        await(observer.query("update store set name = 'new' where id = 101").execute());
        assertEquals("new", await(client.getEntities().forUpdate().findById(Store.class, 101L)).name());
        assertEquals("new", await(client.withConnection(new VertxReactiveConnection(observer),
                bound -> bound.findById(Store.class, 101L))).name());
        assertEquals(1, cache.reads);
        assertEquals(1, cache.writes);
        assertEquals(3, statements.size());
    }

    @Test
    void paddedSqlKeysDoNotTurnRealRowsIntoNegativeCacheEntries() throws Exception {
        await(observer.query("create table steam_game(id char(6) primary key, app_id int)").execute());
        await(observer.query("insert into steam_game values ('game', 7)").execute());
        var client = clientBuilder(false, Game.class).setCacheFactory(new ReactiveCacheFactory() {
            @Override
            public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
                return cache;
            }
        }).build();
        assertEquals("game  ", await(client.findById(Game.class, "game")).id());
        assertEquals(0, cache.writes);
    }

    @Test
    void partitionsByFilterValuesAndDataSourceAndExplainsBypasses() throws Exception {
        class FilteredFactory implements ReactiveCacheFactory, FilterStateAware {
            private final TestCache region;
            private FilterState state;

            FilteredFactory(TestCache region) {
                this.region = region;
            }

            @Override
            public void setFilterState(FilterState state) {
                this.state = state;
            }

            @Override
            public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
                return state.isAffected(type) ? region : null;
            }
        }
        var factory = new FilteredFactory(cache);
        await(observer.query("insert into store_book(name, store_id) values ('one', 101)").execute());
        var first = clientBuilder(false).setCacheFactory("north", factory).addFilters(new Tenant("A")).build();
        var second = clientBuilder(false).setCacheFactory("north", factory).addFilters(new Tenant("B")).build();
        var other = clientBuilder(false).setCacheFactory("south", factory).addFilters(new Tenant("A")).build();
        assertEquals("one", await(first.findById(StoreBook.class, 501L)).name());
        await(observer.query("update store_book set name = 'changed' where id = 501").execute());
        assertEquals("changed", await(second.findById(StoreBook.class, 501L)).name());
        assertEquals("changed", await(other.findById(StoreBook.class, 501L)).name());
        assertEquals("one", await(first.findById(StoreBook.class, 501L)).name());
        assertEquals(3, statements.size());

        var reasons = new ArrayList<Reason>();
        await(clientBuilder(false).setCacheFactory(factory).addFilters(new VisibleBooks())
                .addCacheAbandonedCallback((p, reason) -> reasons.add(reason)).build().findById(StoreBook.class, 501L));
        var simple = new TestCache() {
            @Override
            public boolean isParameterized() {
                return false;
            }
        };
        await(clientBuilder(false).setCacheFactory(new FilteredFactory(simple)).addFilters(new Tenant("A"))
                .addCacheAbandonedCallback((p, reason) -> reasons.add(reason)).build().findById(StoreBook.class, 501L));
        assertEquals(List.of(Reason.CACHEABLE_FILTER_REQUIRED, Reason.PARAMETERIZED_CACHE_REQUIRED), reasons);
        assertEquals(0, simple.reads);
        assertEquals(4, cache.reads);
    }

    @Test
    void anotherConsumersFlushFencesAnEarlierMissEvenWhenTheKeyWasAbsent() throws Exception {
        var snapshot = new CompletableFuture<Void>();
        var resume = new CompletableFuture<Void>();
        var first = clientBuilder(false).setCacheFactory(stores(cache))
                .setExecutor((c, sql, args) -> ReactiveExecutor.DEFAULT.select(c, sql, args).thenCompose(rows -> {
                    snapshot.complete(null);
                    return resume.thenApply(ignored -> rows);
                })).build();
        var second = clientBuilder(false).setCacheFactory(stores(cache)).build();
        var operator = new ReactiveTransactionCacheOperator(null, 8, second.getCaches());
        var connection = new VertxReactiveConnection(observer);
        var pending = first.findById(Store.class, 101L);
        try {
            await(snapshot);
            var tx = await(observer.begin());
            await(operator.initialize(connection));
            await(operator.recordAll(connection));
            await(observer.query("update store set name = 'new' where id = 101").execute());
            await(tx.commit());
            var consumer = await(observer.begin());
            assertEquals(1, await(operator.flush(connection)));
            await(consumer.commit());
        } finally {
            resume.complete(null);
        }
        assertEquals("one", await(pending).name());
        assertEquals(0, cache.writes);
        assertEquals("new", await(second.findById(Store.class, 101L)).name());
        assertEquals("new", await(first.findById(Store.class, 101L)).name());
        assertEquals(1, statements.size());
        assertEquals(1, cache.writes);
    }

    private record Tenant(String name) implements CacheableFilter<StoreBookProps> {
        @Override
        public void filter(FilterArgs<StoreBookProps> args) {
            args.where(args.getTable().id().gt(0L));
        }

        @Override
        public SortedMap<String, Object> getParameters() {
            return ParameterMaps.of("tenant", name);
        }

        @Override
        public boolean isAffectedBy(EntityEvent<?> event) {
            return true;
        }
    }

    private static final class VisibleBooks implements Filter<StoreBookProps> {
        @Override
        public void filter(FilterArgs<StoreBookProps> args) {
            args.where(args.getTable().id().gt(0L));
        }
    }
}
