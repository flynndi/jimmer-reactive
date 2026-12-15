package io.github.flynndi.jimmer.reactive.vertx;

import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlConnectOptions;
import io.vertx.sqlclient.SqlConnection;

abstract class MySqlTestSupport extends VertxTestSupport {

    SqlConnection raw;
    VertxReactiveConnection db;

    SqlConnectOptions connectOptions() {
        return SqlConnectOptions.fromUri(NativeDatabases.MYSQL);
    }

    @Override
    Pool createPool(PoolOptions options) {
        return Pool.pool(connectOptions(), options);
    }

    // Temporary tables, writes and probes must all use the same session.
    @BeforeEach
    void acquire() throws Exception {
        raw = await(pool.getConnection());
        db = new VertxReactiveConnection(raw);
    }

    @AfterEach
    void release() throws Exception {
        if (raw != null)
            await(raw.close());
    }

    ReactiveJSqlClient.Builder clientBuilder(Class<?>... types) {
        return ReactiveJSqlClient.newBuilder().setDialect(new MySqlDialect())
                .setEntityManager(new EntityManager(types)).setConnectionManager(VertxReactiveConnection.manager(pool));
    }
}
