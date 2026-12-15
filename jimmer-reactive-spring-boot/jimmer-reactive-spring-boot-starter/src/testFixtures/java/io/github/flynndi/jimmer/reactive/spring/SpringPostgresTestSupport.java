package io.github.flynndi.jimmer.reactive.spring;

import java.time.Duration;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryOptions;
import io.r2dbc.spi.Option;
import reactor.core.publisher.Mono;

public abstract class SpringPostgresTestSupport {

    protected ConnectionFactory factory;
    protected DatabaseClient db;
    protected TransactionalOperator tx;
    private String schema;

    @BeforeEach
    protected void createSchema() {
        String name = "jr_" + UUID.randomUUID().toString().replace("-", "");
        var options = ConnectionFactoryOptions.parse("r2dbc:" + NativeDatabases.POSTGRES).mutate()
                .option(Option.valueOf("currentSchema"), name);
        factory = ConnectionFactories.get(options.build());
        db = DatabaseClient.create(factory);
        tx = TransactionalOperator.create(new R2dbcTransactionManager(factory));
        await(db.sql("create schema " + name).then());
        schema = name;
    }

    @AfterEach
    protected void dropSchema() {
        if (schema != null) {
            await(db.sql("drop schema " + schema + " cascade").then());
        }
    }

    public static <T> T await(Mono<T> work) {
        return work.block(Duration.ofSeconds(15));
    }
}
