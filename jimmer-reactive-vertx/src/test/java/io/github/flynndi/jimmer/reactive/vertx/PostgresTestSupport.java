package io.github.flynndi.jimmer.reactive.vertx;

import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import io.vertx.core.Future;
import io.vertx.pgclient.PgBuilder;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

abstract class PostgresTestSupport {

    Pool pool;

    @BeforeEach
    void openPool() {
        String uri = System.getenv("JIMMER_TEST_PG_URI");
        boolean configured = uri != null && !uri.isBlank();
        if (!configured && Boolean.getBoolean("jimmer.test.requirePostgres")) {
            fail("-PrequirePostgres requires JIMMER_TEST_PG_URI");
        }
        assumeTrue(configured, "Set JIMMER_TEST_PG_URI to run PostgreSQL tests");

        PgConnectOptions options = PgConnectOptions.fromUri(uri);
        String password = System.getenv("JIMMER_TEST_PG_PASSWORD");
        if (password != null) {
            options.setPassword(password);
        }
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
