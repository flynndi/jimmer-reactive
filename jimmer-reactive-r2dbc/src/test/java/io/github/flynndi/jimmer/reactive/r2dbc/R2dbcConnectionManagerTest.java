package io.github.flynndi.jimmer.reactive.r2dbc;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;

import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryMetadata;
import reactor.core.publisher.Mono;

class R2dbcConnectionManagerTest implements ConnectionFactory {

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
        return () -> "PostgreSQL";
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
        var existing = new R2dbcReactiveConnection(connection);
        var result = R2dbcReactiveConnection.manager(this).execute(existing, CompletableFuture::completedFuture);
        assertSame(existing, result.toCompletableFuture().resultNow());
        assertEquals(0, acquired);
        assertEquals(0, released);
    }
}
