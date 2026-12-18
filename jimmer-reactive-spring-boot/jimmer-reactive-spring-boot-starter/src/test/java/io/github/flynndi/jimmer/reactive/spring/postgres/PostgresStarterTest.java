package io.github.flynndi.jimmer.reactive.spring.postgres;

import static io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport.start;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.springframework.r2dbc.connection.ConnectionFactoryUtils;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;

import io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Parameters;
import io.r2dbc.spi.R2dbcException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

class PostgresStarterTest {

    @Test
    void transactionCacheFollowsBusinessCommitAndRollback() {
        SpringClientTestSupport.assertTransactionCache(NativeDatabases.POSTGRES);
    }

    @Test
    void postgresNeedsTheNullTypeWhenSqlCannotInferIt() {
        try (var context = start(NativeDatabases.POSTGRES)) {
            var client = context.getBean(DatabaseClient.class);
            String sql = "select $1 is null";
            StepVerifier.create(client.sql(sql).bindNull(0, Object.class).mapValue(Boolean.class).one())
                    .expectErrorSatisfies(error -> assertEquals("42P18",
                            assertInstanceOf(R2dbcException.class, error.getCause()).getSqlState()))
                    .verify(Duration.ofSeconds(15));
            StepVerifier.create(client.sql(sql).bind(0, Parameters.in(Long.class)).mapValue(Boolean.class).one())
                    .expectNext(true)
                    .expectComplete()
                    .verify(Duration.ofSeconds(15));
            StepVerifier.create(client.sql(sql).bindNull(0, Long.class).mapValue(Boolean.class).one())
                    .expectNext(true)
                    .expectComplete()
                    .verify(Duration.ofSeconds(15));
        }
    }

    @Test
    void onlyAContextAwareStageJoinsTheSpringTransaction() {
        try (var context = start(NativeDatabases.POSTGRES)) {
            var factory = context.getBean(ConnectionFactory.class);
            var tx = TransactionalOperator.create(context.getBean(R2dbcTransactionManager.class));
            var txId = context.getBean(DatabaseClient.class)
                    .sql("select txid_current()").mapValue(Long.class).one();

            var probe = txId.flatMap(expected -> Mono
                    .deferContextual(subscriber -> Mono.fromCompletionStage(() -> transactionId(factory).toFuture())
                            .doOnNext(id -> assertNotEquals(expected, id))
                            .flatMap(ignored -> Mono
                                    .fromCompletionStage(() -> transactionId(factory).contextWrite(subscriber).toFuture()))
                            .map(expected::equals)));
            StepVerifier.create(tx.transactional(probe))
                    .expectNext(true)
                    .expectComplete()
                    .verify(Duration.ofSeconds(15));
        }
    }

    private static Mono<Long> transactionId(ConnectionFactory factory) {
        return Mono.usingWhen(
                ConnectionFactoryUtils.getConnection(factory),
                connection -> Flux.from(connection.createStatement("select txid_current()").execute())
                        .concatMap(result -> result.map((row, metadata) -> row.get(0, Long.class)))
                        .single(),
                connection -> ConnectionFactoryUtils.releaseConnection(connection, factory));
    }
}
