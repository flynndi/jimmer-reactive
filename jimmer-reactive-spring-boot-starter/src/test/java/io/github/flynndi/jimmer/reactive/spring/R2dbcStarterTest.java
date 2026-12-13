package io.github.flynndi.jimmer.reactive.spring;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Parameters;
import io.r2dbc.spi.R2dbcException;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;
import org.springframework.r2dbc.connection.ConnectionFactoryUtils;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class R2dbcStarterTest {

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class Application {
        // The shared model JAR contains several independent applications.
        @Bean
        EntityManager entityManager() {
            return new EntityManager(SysUser.class, TreeNode.class);
        }
    }

    @Test
    void bootProvidesR2dbcWithoutJdbcOrAWebServer() {
        try (var context = start("postgresql://test@localhost/example", null)) {
            assertNotNull(ReactiveJSqlClient.newBuilder());
            var factory = context.getBean(ConnectionFactory.class);
            assertSame(factory, context.getBean(DatabaseClient.class).getConnectionFactory());
            assertSame(factory, context.getBean(R2dbcTransactionManager.class).getConnectionFactory());
            for (String type : List.of(
                    "org.springframework.jdbc.core.JdbcTemplate", "org.postgresql.Driver",
                    "org.springframework.web.reactive.DispatcherHandler", "io.vertx.sqlclient.SqlClient",
                    "io.quarkus.runtime.Quarkus", "org.babyfish.jimmer.sql.kt.KSqlClient"
            )) {
                assertThrows(ClassNotFoundException.class, () -> Class.forName(type, false, getClass().getClassLoader()), type);
            }
        }
    }

    @Test
    void postgresNeedsTheNullTypeWhenSqlCannotInferIt() {
        try (var context = startPostgres()) {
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

    private static AnnotationConfigApplicationContext startPostgres() {
        var uri = System.getenv("JIMMER_TEST_PG_URI");
        boolean configured = uri != null && !uri.isBlank();
        if (!configured && Boolean.getBoolean("jimmer.test.requirePostgres")) {
            fail("-PrequirePostgres requires JIMMER_TEST_PG_URI");
        }
        assumeTrue(configured, "Set JIMMER_TEST_PG_URI to run PostgreSQL tests");

        return start(uri, System.getenv("JIMMER_TEST_PG_PASSWORD"));
    }

    @Test
    void onlyAContextAwareStageJoinsTheSpringTransaction() {
        try (var context = startPostgres()) {
            var factory = context.getBean(ConnectionFactory.class);
            var tx = TransactionalOperator.create(context.getBean(R2dbcTransactionManager.class));
            var txId = context.getBean(DatabaseClient.class)
                    .sql("select txid_current()").mapValue(Long.class).one();

            var probe = txId.flatMap(expected -> Mono.deferContextual(subscriber ->
                    Mono.fromCompletionStage(() -> transactionId(factory).toFuture())
                            .doOnNext(id -> assertNotEquals(expected, id))
                            .flatMap(ignored -> Mono.fromCompletionStage(() ->
                                    transactionId(factory).contextWrite(subscriber).toFuture()))
                            .map(expected::equals)
            ));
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
                connection -> ConnectionFactoryUtils.releaseConnection(connection, factory)
        );
    }

    private static AnnotationConfigApplicationContext start(String uri, String password) {
        var properties = new HashMap<String, Object>();
        properties.put("spring.r2dbc.url", "r2dbc:" + uri);
        if (password != null) {
            properties.put("spring.r2dbc.password", password);
        }
        properties.put("spring.sql.init.mode", "never");
        var context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", properties));
        context.register(Application.class);
        context.refresh();
        return context;
    }
}
