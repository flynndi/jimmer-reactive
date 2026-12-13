package io.github.flynndi.jimmer.reactive.vertx;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Collection;
import java.util.List;
import java.util.SortedMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.cache.ParameterMaps;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.filter.CacheableFilter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.hr.Department;
import org.babyfish.jimmer.sql.model.hr.Employee;
import org.babyfish.jimmer.sql.model.hr.EmployeeFetcher;
import org.babyfish.jimmer.sql.model.hr.EmployeeProps;
import org.babyfish.jimmer.sql.model.hr.dto.EmployeeView;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.testing.TestCache;

class ReactiveCacheTest {

    private final PendingTreeConnection connection = new PendingTreeConnection();

    private ReactiveJSqlClient client(ReactiveConnection lease, TestCache cache) {
        return builder(completedFuture(lease), cache).build();
    }

    private ReactiveJSqlClient.Builder builder(CompletionStage<ReactiveConnection> lease, TestCache cache) {
        return ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Employee.class, Department.class))
                .setConnectionManager(ReactiveConnectionManager.of(() -> lease, c -> {
                    connection.releases++;
                    return completedFuture(null);
                }))
                .setCacheFactory(new ReactiveCacheFactory() {
                    @Override
                    public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
                        return type.getJavaClass() == Employee.class ? cache : null;
                    }
                });
    }

    @Test
    void aChangedTenantCannotUseAnotherScopeAfterAcquisitionOrDuringCacheLookup() {
        var tenant = new CacheableFilter<EmployeeProps>() {
            String value = "A";

            public SortedMap<String, Object> getParameters() {
                return ParameterMaps.of("tenant", value);
            }

            public boolean isAffectedBy(EntityEvent<?> event) {
                return true;
            }

            public void filter(FilterArgs<EmployeeProps> args) {
                args.where(args.getTable().name().eq(value));
            }
        };
        var lookup = new CompletableFuture<ReactiveCache.Snapshot<Object, Object>>();
        var cache = new TestCache() {
            @Override
            public CompletionStage<Snapshot<Object, Object>> getAll(Scope scope, Collection<Object> keys) {
                reads++;
                return lookup;
            }
        };
        var lease = new CompletableFuture<ReactiveConnection>();
        var client = builder(lease, cache).addFilters(tenant).build();
        var first = client.findById(Employee.class, 1L).toCompletableFuture();
        tenant.value = "B";
        lease.complete(connection);
        assertInstanceOf(IllegalStateException.class, first.exceptionNow());
        assertEquals(0, cache.reads);

        var second = client.findByIds(Employee.class, List.of(1L, 2L)).toCompletableFuture();
        tenant.value = "A";
        lookup.complete(new ReactiveCache.Snapshot<>(java.util.Collections.singletonMap(1L, null), 1L));
        assertInstanceOf(IllegalStateException.class, second.exceptionNow());
        assertEquals(1, cache.reads);
        assertEquals(0, cache.writes);
        assertTrue(connection.bindings.isEmpty());
    }

    @Test
    void cachedRowsAreConvertedToViewsOnlyAfterProjection() {
        var cache = new TestCache();
        var client = client(connection, cache);
        var first = client.findById(EmployeeFetcher.$.name(), 2L).toCompletableFuture();
        connection.reply(row(2L, "Ada"));
        assertEquals("Ada", first.resultNow().name());
        var view = client.findById(EmployeeView.class, 2L).toCompletableFuture().resultNow();
        assertEquals("2", view.getId());
        assertEquals("Ada", view.getName());
        assertEquals(1, connection.bindings.size());
        assertEquals(2, cache.reads);
    }

    @Test
    void cancellationWhileReadingCacheDoesNotStartSqlOrReleaseEarly() {
        var future = new CompletableFuture<ReactiveCache.Snapshot<Object, Object>>();
        var cache = new TestCache() {
            @Override
            public CompletionStage<Snapshot<Object, Object>> getAll(Scope scope, Collection<Object> keys) {
                return future;
            }
        };
        var pending = client(connection, cache).findById(Employee.class, 1L).toCompletableFuture();
        assertTrue(pending.cancel(false));
        assertEquals(0, connection.releases);
        future.complete(new ReactiveCache.Snapshot<>(java.util.Map.of(), 1L));
        assertEquals(1, connection.releases);
        assertTrue(connection.bindings.isEmpty());
        assertEquals(0, cache.writes);
    }

    @Test
    void failedAndCancelledMissesNeverPublish() {
        var cache = new TestCache();
        var client = client(connection, cache);
        var first = client.findById(EmployeeFetcher.$.name(), 2L).toCompletableFuture();
        var failure = new IllegalStateException("query failed");
        connection.reject(failure);
        assertSame(failure, first.exceptionNow());
        var second = client.findById(EmployeeFetcher.$.name(), 2L).toCompletableFuture();
        assertTrue(second.cancel(false));
        connection.reply(row(2L, "Ada"));
        assertEquals(2, connection.releases);
        assertEquals(2, cache.reads);
        assertEquals(0, cache.writes);
    }

    @Test
    void unknownTransactionStateBypassesBothLookupAndWrite() {
        var cache = new TestCache();
        var lease = new ReactiveConnection() {
            @Override
            public boolean isTransactionActive() {
                throw new UnsupportedOperationException();
            }

            @Override
            public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
                return connection.select(sql, args);
            }
        };
        var pending = client(lease, cache).findById(EmployeeFetcher.$.name(), 2L).toCompletableFuture();
        connection.reply(row(2L, "Ada"));
        assertEquals("Ada", pending.resultNow().name());
        assertEquals(0, cache.reads);
        assertEquals(0, cache.writes);
    }
}
