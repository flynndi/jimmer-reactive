package io.github.flynndi.jimmer.reactive.vertx;

import org.babyfish.jimmer.sql.dialect.MariaDbDialect;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

class MariaDbContractTest extends VertxContractTestSupport {
    MariaDbContractTest() {
        super(new MariaDbDialect());
    }

    @Override
    Pool createPool(PoolOptions options) {
        return MySQLBuilder.pool().connectingTo(MySQLConnectOptions.fromUri(NativeDatabases.MARIADB)).with(options).build();
    }
}
