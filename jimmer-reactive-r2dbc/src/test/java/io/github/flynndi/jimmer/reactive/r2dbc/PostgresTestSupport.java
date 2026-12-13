package io.github.flynndi.jimmer.reactive.r2dbc;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryOptions;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import reactor.core.publisher.Mono;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

abstract class PostgresTestSupport {

    ConnectionFactory factory;
    Connection connection;
    R2dbcReactiveConnection db;

    @BeforeEach
    void openConnection() throws Exception {
        String uri = System.getenv("JIMMER_TEST_PG_URI");
        boolean configured = uri != null && !uri.isBlank();
        if (!configured && Boolean.getBoolean("jimmer.test.requirePostgres")) {
            fail("-PrequirePostgres requires JIMMER_TEST_PG_URI");
        }
        assumeTrue(configured, "Set JIMMER_TEST_PG_URI to run PostgreSQL tests");

        var options = ConnectionFactoryOptions.parse("r2dbc:" + uri).mutate();
        String password = System.getenv("JIMMER_TEST_PG_PASSWORD");
        if (password != null) {
            options.option(ConnectionFactoryOptions.PASSWORD, password);
        }
        factory = ConnectionFactories.get(options.build());
        connection = await(Mono.from(factory.create()).toFuture());
        db = new R2dbcReactiveConnection(connection);
    }

    ReactiveJSqlClient.Builder clientBuilder(Class<?>... types) {
        return ReactiveJSqlClient.newBuilder()
                .setDialect(new R2dbcPostgresDialect())
                .setExecutor(R2dbcReactiveExecutor.INSTANCE)
                .setEntityManager(new EntityManager(types))
                .setConnectionManager(ReactiveConnectionManager.of(
                        () -> completedFuture(db), used -> completedFuture(null)
                ));
    }

    @AfterEach
    void closeConnection() throws Exception {
        if (connection != null) {
            await(Mono.from(connection.close()).toFuture());
        }
    }

    static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }
}
