package io.github.flynndi.jimmer.reactive.spring.postgres.cache;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.SortedMap;
import java.util.concurrent.CompletableFuture;

import org.babyfish.jimmer.sql.cache.CacheAbandonedCallback;
import org.babyfish.jimmer.sql.cache.ParameterMaps;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.filter.CacheableFilter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.babyfish.jimmer.sql.model.SysUserProps;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.SpringContextTestSupport;
import io.github.flynndi.jimmer.reactive.spring.SpringContextTestSupport.UserCache;
import io.github.flynndi.jimmer.reactive.spring.WarmCache;
import io.github.flynndi.jimmer.reactive.testing.TestCache;
import io.r2dbc.spi.Connection;
import reactor.core.publisher.Mono;

class CacheFactoryTest extends PostgresTestSupport {

    @Test
    void cacheHitsAndTransactionalReadsShareOneClientAndRespectTheSelectedFactory() {
        var cache = new WarmCache();
        var wrong = ReactiveConnectionManager.of(() -> CompletableFuture.<ReactiveConnection> failedFuture(
                new AssertionError("A custom manager escaped Spring")), c -> CompletableFuture.completedFuture(null));
        try (var ctx = SpringContextTestSupport.context(factory, c -> {
            c.registerBean(EntityManager.class, () -> new EntityManager(TreeNode.class));
            c.registerBean(ReactiveCacheFactory.class, () -> cache);
            c.registerBean(ReactiveCustomizer.class, () -> b -> b.setConnectionManager(wrong).setSlaveConnectionManager(wrong));
        })) {
            var client = ctx.getBean(ReactorJSqlClient.class);
            assertEquals("default", client.getCaches().getDataSource());
            assertSame(cache, client.getCaches().getObjectCache(TreeNode.class));
            assertNull(SpringContextTestSupport.runtime(ctx).getSlaveConnectionManager());
            var read = client.findOneById(TreeNodeFetcher.$.name(), 1L).map(TreeNode::name);
            assertEquals("cached", await(read));
            var probe = db.sql("select name from tree_node").mapValue(String.class).one();
            var names = await(tx.transactional(probe.flatMap(expected -> read.map(result -> {
                assertEquals(expected, result);
                return result;
            }))));
            assertNotEquals("cached", names);
            assertEquals(1, cache.reads);
        }
    }

    @Test
    void cancellingAfterOneRowDoesNotPopulateTheObjectCache() {
        await(db.sql("insert into sys_user(id, account) values (1, 'first'), (2, 'second')").then());
        var cache = new TestCache();
        var client = ReactorJSqlClient.create(factory,
                clientBuilder(SysUser.class).setCacheFactory(new UserCache(cache)).build());
        var t = SysUserTable.$;
        var fields = SysUserFetcher.$.account();
        var rows = client.createQuery(t).orderBy(t.id()).select(t.fetch(fields)).stream(1);
        assertEquals("first", await(tx.transactional(rows.next())).account());
        assertEquals(0, cache.reads);
        assertEquals(0, cache.writes);

        await(db.sql("update sys_user set account = 'changed' where id = 1").then());
        var lookup = client.findOneById(fields, 1L);
        assertEquals("changed", await(lookup).account());
        assertEquals("changed", await(lookup).account());
        assertEquals(2, cache.reads);
        assertEquals(1, cache.writes);
    }

    private record Tenant(String area) implements CacheableFilter<SysUserProps> {
        @Override
        public void filter(FilterArgs<SysUserProps> args) {
            args.where(args.getTable().area().eq(area));
        }

        @Override
        public SortedMap<String, Object> getParameters() {
            return ParameterMaps.of("tenant", area);
        }

        @Override
        public boolean isAffectedBy(EntityEvent<?> event) {
            return true;
        }
    }

    @Test
    void tenantViewsCacheHitsAndMissesIndependentlyAndExplicitReadsNeverRefill() {
        await(db.sql("insert into sys_user(id, account, area) values (1, 'original', 'north')").then());
        var north = new Tenant("north");
        var south = new Tenant("south");
        var cache = new TestCache();
        try (var ctx = SpringContextTestSupport.context(factory, c -> {
            c.registerBean(EntityManager.class, () -> new EntityManager(SysUser.class));
            c.registerBean(ReactiveCacheFactory.class, () -> new UserCache(cache));
            c.registerBean(ReactiveCustomizer.class, () -> b -> b.addDisabledFilters(north, south));
        })) {
            var client = ctx.getBean(ReactorJSqlClient.class);
            var fields = SysUserFetcher.$.account();
            Mono<String> read = Mono.deferContextual(context -> {
                Tenant tenant = context.get(Tenant.class);
                return client.filters(cfg -> cfg.enable(tenant)).findById(fields, 1L).map(SysUser::account);
            });
            var visible = read.contextWrite(context -> context.put(Tenant.class, north));
            var hidden = read.contextWrite(context -> context.put(Tenant.class, south));
            assertEquals(0, cache.reads);
            assertEquals("original", await(visible));
            assertNull(await(hidden));
            assertEquals(2, cache.writes);

            // Change the database behind the cache so the explicit read must see a different value.
            await(db.sql("update sys_user set account = 'current' where id = 1").then());
            var explicit = Mono.usingWhen(Mono.from(factory.create()),
                    raw -> client.withConnection(new R2dbcReactiveConnection(raw),
                            bound -> bound.filters(cfg -> cfg.enable(north)).findOneById(fields, 1L)),
                    Connection::close);
            assertEquals("current", await(explicit).account());
            assertNull(await(hidden));
            assertEquals("original", await(visible));
            assertEquals(4, cache.reads);
            assertEquals(2, cache.writes);
        }
    }

    @Test
    void springCallbackExplainsWhyTenantParametersCannotUseASimpleRegion() {
        var cache = new TestCache() {
            @Override
            public boolean isParameterized() {
                return false;
            }
        };
        var reasons = new ArrayList<CacheAbandonedCallback.Reason>();
        try (var ctx = SpringContextTestSupport.context(factory, c -> {
            c.registerBean(EntityManager.class, () -> new EntityManager(SysUser.class));
            c.registerBean(ReactiveCacheFactory.class, () -> new UserCache(cache));
            c.registerBean(Tenant.class, () -> new Tenant("north"));
            c.registerBean(CacheAbandonedCallback.class, () -> (prop, reason) -> {
                assertSame(SysUserProps.ID.unwrap(), prop);
                reasons.add(reason);
            });
        })) {
            assertNull(await(ctx.getBean(ReactorJSqlClient.class).findById(SysUser.class, 1L)));
            assertEquals(List.of(CacheAbandonedCallback.Reason.PARAMETERIZED_CACHE_REQUIRED), reasons);
            assertEquals(0, cache.reads);
            assertEquals(0, cache.writes);
        }
    }
}
