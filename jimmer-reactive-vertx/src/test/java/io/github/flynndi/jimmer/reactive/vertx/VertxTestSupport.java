package io.github.flynndi.jimmer.reactive.vertx;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBook;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookDraft;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreDraft;
import io.vertx.core.Future;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

public abstract class VertxTestSupport {

    protected Pool pool;

    @BeforeEach
    protected void openPool() {
        pool = createPool(new PoolOptions().setMaxSize(poolSize()));
    }

    protected int poolSize() {
        return 1;
    }

    protected abstract Pool createPool(PoolOptions options);

    @AfterEach
    protected void closePool() throws Exception {
        if (pool != null) {
            await(pool.close());
        }
    }

    protected static <T> T await(Future<T> future) throws Exception {
        return await(future.toCompletionStage());
    }

    protected static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    protected static StoreBook book(String name) {
        var store = StoreDraft.$.produce(d -> d.setName("new store"));
        return StoreBookDraft.$.produce(d -> d.setName(name).setStore(store));
    }
}
