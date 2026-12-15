package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.babyfish.jimmer.meta.ImmutableType;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.testing.TestCache;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.Store;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreTable;

class PostgresCacheMarkerTest extends PostgresSaveSupport {

    @Test
    void observedUpdateKeepsItsMarkerWithoutJsonDatabind() throws Exception {
        var operator = new ReactiveTransactionCacheOperator(null, 8, () -> completedFuture(null));
        var client = clientBuilder(true).setTransactionCacheOperator(operator)
                .setCacheFactory(new ReactiveCacheFactory() {
                    public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
                        return new TestCache();
                    }
                }).build();
        client.getTriggers(true).addEntityListener(Store.class, event -> {
        });
        var connection = new VertxReactiveConnection(observer);
        var tx = await(observer.begin());
        try {
            await(operator.initialize(connection));
            await(observer.query("insert into store(name) values ('before')").execute());
            var store = StoreTable.$;
            int updated = await(
                    client.withConnection(connection, sql -> sql.createUpdate(store).set(store.name(), "after").execute()));
            assertEquals(1, updated);
            var markers = await(observer.query("select entity_type from " +
                    ReactiveTransactionCacheOperator.TABLE_NAME + " where entity_type is null").execute());
            assertEquals(1, markers.size());
        } finally {
            await(tx.rollback());
        }
    }
}
