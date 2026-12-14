package io.github.flynndi.jimmer.reactive.r2dbc;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.dialect.*;
import org.babyfish.jimmer.sql.model.DatabaseItem;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;
import io.github.flynndi.jimmer.reactive.testing.DatabaseTests;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.r2dbc.spi.R2dbcException;
import reactor.core.publisher.Mono;

abstract class R2dbcContractTestSupport extends R2dbcTestSupport implements DatabaseTests {

    R2dbcContractTestSupport(String uri, Dialect dialect) {
        super(uri, dialect);
    }

    @Override
    public ReactiveConnection session() {
        return db;
    }

    @Override
    public Peer peer() throws Exception {
        var raw = await(Mono.from(factory.create()).toFuture());
        try {
            await(Mono.from(raw.beginTransaction()).toFuture());
            return new Peer(new R2dbcReactiveConnection(raw), () -> {
                try {
                    await(Mono.from(raw.rollbackTransaction()).toFuture());
                } finally {
                    await(Mono.from(raw.close()).toFuture());
                }
            });
        } catch (Exception failure) {
            await(Mono.from(raw.close()).toFuture());
            throw failure;
        }
    }

    @Override
    public ReactiveJSqlClient.Builder itemBuilder() {
        return clientBuilder(DatabaseItem.class);
    }

    @Override
    public void begin() throws Exception {
        await(Mono.from(connection.beginTransaction()).toFuture());
    }

    @Override
    public void commit() throws Exception {
        await(Mono.from(connection.commitTransaction()).toFuture());
        restoreAutoCommit();
    }

    @Override
    public void rollback() throws Exception {
        await(Mono.from(connection.rollbackTransaction()).toFuture());
        restoreAutoCommit();
    }

    // Oracle leaves the session in manual commit mode. The caller owns that state.
    private void restoreAutoCommit() throws Exception {
        if (!connection.isAutoCommit())
            await(Mono.from(connection.setAutoCommit(true)).toFuture());
    }

    @Test
    void cacheLogPreservesKeysAndReasonWithAnAvailableJsonCodec() throws Exception {
        var type = ImmutableType.get(DatabaseItem.class);
        var calls = new AtomicInteger();
        var invalidator = new ReactiveCacheInvalidator() {
            @Override
            public CompletionStage<Void> invalidateAll() {
                return fail("Expected exact keys");
            }

            @Override
            public CompletionStage<Void> invalidateKeys(ImmutableType owner, ImmutableProp prop, Set<?> keys, String reason) {
                assertSame(type, owner);
                assertNull(prop);
                if (calls.getAndIncrement() == 0) {
                    assertEquals("test", reason);
                    assertEquals(Set.of(41L, 42L), keys);
                } else {
                    assertNull(reason);
                    assertEquals(Set.of(43L), keys);
                }
                return CompletableFuture.completedFuture(null);
            }
        };
        var log = new ReactiveTransactionCacheOperator(DatabaseProduct.fromName(db.databaseProductName()),
                UUID.randomUUID().toString(), null, 8, invalidator, null);
        begin();
        await(log.initialize(db));
        commit();
        begin();
        await(log.deleteAll(db, type, List.of(41L, 42L, 41L), "test"));
        await(log.recordChanges(db, () -> false, collect -> {
            collect.accept(type.getIdProp(), 43L);
            return CompletableFuture.completedFuture(1);
        }));
        commit();
        begin();
        assertEquals(2, await(log.flush(db)));
        assertEquals(2, calls.get());
        commit();
    }

    @Override
    public void assertDriverFailure(Throwable failure) {
        assertInstanceOf(R2dbcException.class, failure);
    }
}

@Tag("postgres")
class PostgresContractTest extends R2dbcContractTestSupport {
    PostgresContractTest() {
        super(NativeDatabases.POSTGRES, new R2dbcPostgresDialect());
    }
}

@Tag("mysql")
class MySqlContractTest extends R2dbcContractTestSupport {
    MySqlContractTest() {
        super(NativeDatabases.MYSQL, new MySqlDialect());
    }
}

@Tag("mariadb")
class MariaDbContractTest extends R2dbcContractTestSupport {
    MariaDbContractTest() {
        super(NativeDatabases.MARIADB, new MariaDbDialect());
    }
}

@Tag("h2")
class H2ContractTest extends R2dbcContractTestSupport {
    H2ContractTest() {
        super(NativeDatabases.h2(), new H2Dialect());
    }
}

@Tag("sqlserver")
class SqlServerContractTest extends R2dbcContractTestSupport {
    SqlServerContractTest() {
        super(NativeDatabases.SQL_SERVER, new SqlServerDialect());
    }
}

@Tag("oracle")
class OracleContractTest extends R2dbcContractTestSupport {
    OracleContractTest() {
        super(NativeDatabases.ORACLE_R2DBC, new OracleDialect());
    }
}
