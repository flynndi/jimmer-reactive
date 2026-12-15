package io.github.flynndi.jimmer.reactive.vertx.sqlserver;

import org.babyfish.jimmer.sql.dialect.SqlServerDialect;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.github.flynndi.jimmer.reactive.vertx.VertxContractTestSupport;
import io.vertx.mssqlclient.MSSQLBuilder;
import io.vertx.mssqlclient.MSSQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

class SqlServerContractTest extends VertxContractTestSupport {
    SqlServerContractTest() {
        super(new SqlServerDialect());
    }

    @Override
    protected Pool createPool(PoolOptions options) {
        return MSSQLBuilder.pool().connectingTo(MSSQLConnectOptions.fromUri(NativeDatabases.SQL_SERVER))
                .with(options).build();
    }
}
