package io.github.flynndi.jimmer.reactive.r2dbc;

import static java.util.concurrent.CompletableFuture.completedFuture;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import reactor.core.publisher.Mono;

public abstract class R2dbcTestSupport {

    private final String uri;
    private final Dialect dialect;

    protected R2dbcTestSupport(String uri, Dialect dialect) {
        this.uri = uri;
        this.dialect = dialect;
    }

    protected ConnectionFactory factory;
    protected Connection connection;
    protected R2dbcReactiveConnection db;

    @BeforeEach
    protected void openConnection() throws Exception {
        factory = ConnectionFactories.get("r2dbc:" + uri);
        connection = await(Mono.from(factory.create()).toFuture());
        db = new R2dbcReactiveConnection(connection);
    }

    protected R2dbcDriver connectionDriver() {
        return R2dbcDriver.forProduct(db.databaseProductName());
    }

    protected ReactiveJSqlClient.Builder clientBuilder(Class<?>... types) {
        return ReactiveJSqlClient.newBuilder()
                .setDialect(dialect)
                .setExecutor(R2dbcReactiveExecutor.INSTANCE)
                .setEntityManager(new EntityManager(types))
                .setConnectionManager(ReactiveConnectionManager.of(
                        () -> completedFuture(db), used -> completedFuture(null)));
    }

    protected ReactiveJSqlClient recordingClient(Consumer<String> onSelect, Class<?>... types) {
        return clientBuilder(types).setExecutor(new R2dbcReactiveExecutor((c, sql, args) -> {
            onSelect.accept(sql);
            return ReactiveExecutor.DEFAULT.select(c, sql, args);
        })).build();
    }

    @AfterEach
    protected void closeConnection() throws Exception {
        if (connection != null) {
            await(Mono.from(connection.close()).toFuture());
        }
    }

    public static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }
}
