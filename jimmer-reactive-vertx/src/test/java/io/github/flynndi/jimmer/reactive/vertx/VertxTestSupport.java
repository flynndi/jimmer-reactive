package io.github.flynndi.jimmer.reactive.vertx;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import io.vertx.core.Future;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

abstract class VertxTestSupport {

    Pool pool;

    @BeforeEach
    void openPool() {
        pool = createPool(new PoolOptions().setMaxSize(poolSize()));
    }

    int poolSize() {
        return 1;
    }

    abstract Pool createPool(PoolOptions options);

    @AfterEach
    void closePool() throws Exception {
        if (pool != null) {
            await(pool.close());
        }
    }

    static <T> T await(Future<T> future) throws Exception {
        return await(future.toCompletionStage());
    }

    static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }
}
