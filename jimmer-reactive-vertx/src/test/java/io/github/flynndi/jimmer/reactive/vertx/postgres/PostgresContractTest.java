package io.github.flynndi.jimmer.reactive.vertx.postgres;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.github.flynndi.jimmer.reactive.vertx.VertxContractTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.vertx.pgclient.PgBuilder;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

class PostgresContractTest extends VertxContractTestSupport {
    PostgresContractTest() {
        super(new VertxPostgresDialect());
    }

    @Override
    protected Pool createPool(PoolOptions options) {
        return PgBuilder.pool().connectingTo(PgConnectOptions.fromUri(NativeDatabases.POSTGRES)).with(options).build();
    }
}
