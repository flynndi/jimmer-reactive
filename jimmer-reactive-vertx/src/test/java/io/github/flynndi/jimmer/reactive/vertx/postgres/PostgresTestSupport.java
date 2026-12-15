package io.github.flynndi.jimmer.reactive.vertx.postgres;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.github.flynndi.jimmer.reactive.vertx.VertxTestSupport;
import io.vertx.pgclient.PgBuilder;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

abstract class PostgresTestSupport extends VertxTestSupport {

    @Override
    protected Pool createPool(PoolOptions poolOptions) {
        PgConnectOptions options = PgConnectOptions.fromUri(NativeDatabases.POSTGRES);
        configurePool(options, poolOptions);
        return PgBuilder.pool().connectingTo(options).with(poolOptions).build();
    }

    void configurePool(PgConnectOptions options, PoolOptions poolOptions) {
    }
}
