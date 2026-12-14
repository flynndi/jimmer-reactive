package io.github.flynndi.jimmer.reactive.r2dbc;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.dialect.SQLiteDialect;
import org.babyfish.jimmer.sql.dialect.TiDBDialect;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryMetadata;
import reactor.core.publisher.Mono;
import reactor.util.context.Context;

class R2dbcConnectionManagerTest implements ConnectionFactory {

    private String product = "PostgreSQL";
    private int acquired;
    private int released;
    private Mono<Void> close = Mono.empty();
    private final Connection connection = (Connection) Proxy.newProxyInstance(
            Connection.class.getClassLoader(), new Class<?>[] { Connection.class }, (proxy, method, args) -> {
                if (!method.getName().equals("close")) {
                    throw new AssertionError(method);
                }
                return Mono.defer(() -> {
                    released++;
                    return close;
                });
            });
    private Mono<Connection> acquisition = Mono.just(connection);

    @Override
    public Mono<Connection> create() {
        acquired++;
        return acquisition;
    }

    @Override
    public ConnectionFactoryMetadata getMetadata() {
        return () -> product;
    }

    @Test
    void usesFactoryMetadataOnceAndRetainsTheDriverAcrossSubscriberContexts() {
        product = "Microsoft SQL Server";
        var manager = R2dbcReactiveConnection.manager(this);
        assertEquals(0, acquired);
        product = "unknown";
        var sql = manager.execute(c -> {
            var scoped = ((R2dbcReactiveConnection) c).withContext(Context.empty(), raw -> false);
            return completedFuture(scoped.renderSql("select ?", List.of(8), 1));
        }).toCompletableFuture().resultNow();
        assertEquals("select @P0", sql);
        assertEquals(1, acquired);
        assertEquals(1, released);
    }

    @Test
    void hiddenMetadataRequiresExplicitSelectionBeforeAcquisition() {
        product = null;
        assertThrows(IllegalArgumentException.class, () -> R2dbcReactiveConnection.manager(this));
        product = "unknown";
        assertThrows(IllegalArgumentException.class, () -> R2dbcReactiveConnection.manager(this));
        assertEquals(0, acquired);
        var manager = R2dbcReactiveConnection.manager(this, R2dbcDriver.ORACLE);
        var sql = manager.execute(c -> completedFuture(c.renderSql("select ?", List.of(8), 1)));
        assertEquals("select :P0", sql.toCompletableFuture().resultNow());
        assertEquals(1, released);
    }

    @Test
    void rejectsConflictingBuiltInDialectBeforeSqlAndReturnsTheConnection() {
        var client = ReactiveJSqlClient.newBuilder().setDialect(new MySqlDialect())
                .setEntityManager(new EntityManager(SysUser.class))
                .setConnectionManager(R2dbcReactiveConnection.manager(this)).build();
        var failure = client.findById(SysUser.class, 1L).toCompletableFuture().exceptionNow();
        assertInstanceOf(IllegalArgumentException.class, failure);
        assertTrue(failure.getMessage().contains("MySqlDialect"));
        assertEquals(1, released);
        var custom = new MySqlDialect() {
        };
        var db = new R2dbcReactiveConnection(connection, R2dbcDriver.POSTGRESQL);
        assertDoesNotThrow(() -> db.validateDialect(custom));
        assertThrows(IllegalArgumentException.class, () -> db.validateDialect(new SQLiteDialect()));
        assertThrows(IllegalArgumentException.class, () -> db.validateDialect(new TiDBDialect()));
    }

    @Test
    void failedOrEmptyAcquisitionSkipsWorkAndRelease() {
        var manager = R2dbcReactiveConnection.manager(this);
        var failure = new IllegalStateException("create");
        acquisition = Mono.error(failure);
        assertSame(failure, manager.execute(c -> fail()).toCompletableFuture().exceptionNow());
        acquisition = Mono.empty();
        var error = manager.execute(c -> fail()).toCompletableFuture().exceptionNow();
        assertEquals("Acquisition returned no connection", error.getMessage());
        assertEquals(0, released);
    }

    @Test
    void waitsForCloseAndPropagatesFailureWithoutRetrying() {
        var pending = new CompletableFuture<Void>();
        close = Mono.fromFuture(pending);
        var result = R2dbcReactiveConnection.manager(this).execute(c -> completedFuture(1)).toCompletableFuture();
        assertFalse(result.isDone());
        var failure = new IllegalStateException("close");
        pending.completeExceptionally(failure);
        assertSame(failure, result.exceptionNow());
        assertEquals(1, acquired);
        assertEquals(1, released);
    }

    @Test
    void explicitConnectionRemainsCallerOwned() {
        var existing = new R2dbcReactiveConnection(connection, R2dbcDriver.POSTGRESQL);
        var result = R2dbcReactiveConnection.manager(this).execute(existing, CompletableFuture::completedFuture);
        assertSame(existing, result.toCompletableFuture().resultNow());
        assertEquals(0, acquired);
        assertEquals(0, released);
    }
}
