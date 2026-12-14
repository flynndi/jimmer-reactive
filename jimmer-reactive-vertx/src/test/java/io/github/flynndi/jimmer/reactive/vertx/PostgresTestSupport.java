package io.github.flynndi.jimmer.reactive.vertx;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.vertx.core.Future;
import io.vertx.pgclient.PgBuilder;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

@Tag("postgres")
abstract class PostgresTestSupport {

    Pool pool;

    @BeforeEach
    void openPool() {
        PgConnectOptions options = PgConnectOptions.fromUri(NativeDatabases.POSTGRES);
        var poolOptions = new PoolOptions().setMaxSize(1);
        configurePool(options, poolOptions);
        pool = PgBuilder.pool()
                .connectingTo(options)
                .with(poolOptions)
                .build();
    }

    void configurePool(PgConnectOptions options, PoolOptions poolOptions) {
    }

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
