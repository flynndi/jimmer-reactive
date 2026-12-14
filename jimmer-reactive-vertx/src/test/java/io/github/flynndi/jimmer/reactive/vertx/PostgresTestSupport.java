package io.github.flynndi.jimmer.reactive.vertx;

import org.junit.jupiter.api.Tag;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.vertx.pgclient.PgBuilder;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

@Tag("postgres")
abstract class PostgresTestSupport extends VertxTestSupport {

    @Override
    Pool createPool(PoolOptions poolOptions) {
        PgConnectOptions options = PgConnectOptions.fromUri(NativeDatabases.POSTGRES);
        configurePool(options, poolOptions);
        return PgBuilder.pool().connectingTo(options).with(poolOptions).build();
    }

    void configurePool(PgConnectOptions options, PoolOptions poolOptions) {
    }
}
