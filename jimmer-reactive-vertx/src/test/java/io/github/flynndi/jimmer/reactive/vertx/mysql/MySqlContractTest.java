package io.github.flynndi.jimmer.reactive.vertx.mysql;

import org.babyfish.jimmer.sql.dialect.MySqlDialect;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.github.flynndi.jimmer.reactive.vertx.VertxContractTestSupport;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

class MySqlContractTest extends VertxContractTestSupport {
    MySqlContractTest() {
        super(new MySqlDialect());
    }

    @Override
    protected Pool createPool(PoolOptions options) {
        return MySQLBuilder.pool().connectingTo(MySQLConnectOptions.fromUri(NativeDatabases.MYSQL)).with(options).build();
    }
}
