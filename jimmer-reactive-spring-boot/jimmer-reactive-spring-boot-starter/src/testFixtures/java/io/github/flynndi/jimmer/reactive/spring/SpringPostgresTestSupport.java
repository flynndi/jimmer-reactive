package io.github.flynndi.jimmer.reactive.spring;

import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.time.Duration;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;

import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryOptions;
import io.r2dbc.spi.Option;
import reactor.core.publisher.Mono;

public abstract class SpringPostgresTestSupport {

    ConnectionFactory factory;
    DatabaseClient db;
    TransactionalOperator tx;
    private String schema;

    @BeforeEach
    void createSchema() {
        String uri = System.getenv("JIMMER_TEST_PG_URI");
        boolean configured = uri != null && !uri.isBlank();
        if (!configured && Boolean.getBoolean("jimmer.test.requirePostgres")) {
            fail("-PrequirePostgres requires JIMMER_TEST_PG_URI");
        }
        assumeTrue(configured, "Set JIMMER_TEST_PG_URI to run PostgreSQL tests");
        String name = "jr_" + UUID.randomUUID().toString().replace("-", "");
        var options = ConnectionFactoryOptions.parse("r2dbc:" + uri).mutate()
                .option(Option.valueOf("currentSchema"), name);
        String password = System.getenv("JIMMER_TEST_PG_PASSWORD");
        if (password != null) {
            options.option(ConnectionFactoryOptions.PASSWORD, password);
        }
        factory = ConnectionFactories.get(options.build());
        db = DatabaseClient.create(factory);
        tx = TransactionalOperator.create(new R2dbcTransactionManager(factory));
        await(db.sql("create schema " + name).then());
        schema = name;
    }

    @AfterEach
    void dropSchema() {
        if (schema != null) {
            await(db.sql("drop schema " + schema + " cascade").then());
        }
    }

    static <T> T await(Mono<T> work) {
        return work.block(Duration.ofSeconds(15));
    }
}
