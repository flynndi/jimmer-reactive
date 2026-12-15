package io.github.flynndi.jimmer.reactive.vertx.oracle;

import org.babyfish.jimmer.sql.dialect.OracleDialect;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.github.flynndi.jimmer.reactive.vertx.VertxContractTestSupport;
import io.vertx.oracleclient.OracleBuilder;
import io.vertx.oracleclient.OracleConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

class OracleContractTest extends VertxContractTestSupport {
    OracleContractTest() {
        super(new OracleDialect());
    }

    @Override
    protected Pool createPool(PoolOptions options) {
        var connect = OracleConnectOptions.fromUri(NativeDatabases.ORACLE)
                .setUser(NativeDatabases.ORACLE_USER).setPassword(NativeDatabases.ORACLE_PASSWORD);
        return OracleBuilder.pool().connectingTo(connect).with(options).build();
    }
}
