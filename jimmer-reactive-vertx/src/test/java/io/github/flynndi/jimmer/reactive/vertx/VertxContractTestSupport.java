package io.github.flynndi.jimmer.reactive.vertx;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import org.babyfish.jimmer.sql.dialect.*;
import org.babyfish.jimmer.sql.model.DatabaseItem;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.testing.DatabaseTests;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.vertx.mssqlclient.MSSQLBuilder;
import io.vertx.mssqlclient.MSSQLConnectOptions;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.oracleclient.OracleBuilder;
import io.vertx.oracleclient.OracleConnectOptions;
import io.vertx.pgclient.PgBuilder;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.sqlclient.*;

abstract class VertxContractTestSupport extends VertxTestSupport implements DatabaseTests {

    private final Dialect dialect;
    private SqlConnection raw;
    private VertxReactiveConnection db;
    private Transaction tx;

    VertxContractTestSupport(Dialect dialect) {
        this.dialect = dialect;
    }

    @Override
    int poolSize() {
        return 2;
    }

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

    @Override
    public ReactiveConnection session() {
        return db;
    }

    @Override
    public Peer peer() throws Exception {
        var other = await(pool.getConnection());
        try {
            var transaction = await(other.begin());
            return new Peer(new VertxReactiveConnection(other), () -> {
                try {
                    await(transaction.rollback());
                } finally {
                    await(other.close());
                }
            });
        } catch (Exception failure) {
            await(other.close());
            throw failure;
        }
    }

    @Override
    public ReactiveJSqlClient.Builder itemBuilder() {
        return ReactiveJSqlClient.newBuilder().setDialect(dialect)
                .setEntityManager(new EntityManager(DatabaseItem.class))
                .setConnectionManager(ReactiveConnectionManager.of(() -> completedFuture(db), c -> completedFuture(null)));
    }

    @Override
    public void begin() throws Exception {
        tx = await(raw.begin());
    }

    @Override
    public void commit() throws Exception {
        await(tx.commit());
    }

    @Override
    public void rollback() throws Exception {
        await(tx.rollback());
    }

    @Override
    public void assertDriverFailure(Throwable failure) {
        assertInstanceOf(DatabaseException.class, failure);
    }
}

@Tag("postgres")
class PostgresContractTest extends VertxContractTestSupport {
    PostgresContractTest() {
        super(new VertxPostgresDialect());
    }

    @Override
    Pool createPool(PoolOptions options) {
        return PgBuilder.pool().connectingTo(PgConnectOptions.fromUri(NativeDatabases.POSTGRES)).with(options).build();
    }
}

@Tag("mysql")
class MySqlContractTest extends VertxContractTestSupport {
    MySqlContractTest() {
        super(new MySqlDialect());
    }

    @Override
    Pool createPool(PoolOptions options) {
        return MySQLBuilder.pool().connectingTo(MySQLConnectOptions.fromUri(NativeDatabases.MYSQL)).with(options).build();
    }
}

@Tag("mariadb")
class MariaDbContractTest extends VertxContractTestSupport {
    MariaDbContractTest() {
        super(new MariaDbDialect());
    }

    @Override
    Pool createPool(PoolOptions options) {
        return MySQLBuilder.pool().connectingTo(MySQLConnectOptions.fromUri(NativeDatabases.MARIADB)).with(options).build();
    }
}

@Tag("sqlserver")
class SqlServerContractTest extends VertxContractTestSupport {
    SqlServerContractTest() {
        super(new SqlServerDialect());
    }

    @Override
    Pool createPool(PoolOptions options) {
        return MSSQLBuilder.pool().connectingTo(MSSQLConnectOptions.fromUri(NativeDatabases.SQL_SERVER))
                .with(options).build();
    }
}

@Tag("oracle")
class OracleContractTest extends VertxContractTestSupport {
    OracleContractTest() {
        super(new OracleDialect());
    }

    @Override
    Pool createPool(PoolOptions options) {
        var connect = OracleConnectOptions.fromUri(NativeDatabases.ORACLE)
                .setUser(NativeDatabases.ORACLE_USER).setPassword(NativeDatabases.ORACLE_PASSWORD);
        return OracleBuilder.pool().connectingTo(connect).with(options).build();
    }
}
