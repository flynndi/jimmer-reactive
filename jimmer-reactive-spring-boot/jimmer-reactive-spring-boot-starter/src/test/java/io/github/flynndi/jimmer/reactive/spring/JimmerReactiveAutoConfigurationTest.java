package io.github.flynndi.jimmer.reactive.spring;

import static io.github.flynndi.jimmer.reactive.spring.R2dbcStarterTest.application;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;

import org.babyfish.jimmer.sql.dialect.*;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.pg.JsonWrapper;
import org.babyfish.jimmer.sql.model.placeholders.PlayerTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.BeansException;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.r2dbc.ConnectionFactoryDecorator;
import org.springframework.boot.r2dbc.autoconfigure.R2dbcAutoConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.env.MapPropertySource;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcPostgresDialect;
import io.github.flynndi.jimmer.reactive.spring.autoconfigure.JimmerReactiveProperties;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryMetadata;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

class JimmerReactiveAutoConfigurationTest {

    private final Factory selected = new Factory();

    @EnableAutoConfiguration
    static class ScanningApplication {
    }

    @Test
    void scansSerializedPropertiesWithoutAnEntityManagerBean() {
        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean(ConnectionFactory.class, () -> selected);
            // The APT test JAR also contains Player, whose mappings use Spring placeholders.
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("mappings", Map.of(
                    "schema", "sports", "tables.player", "players",
                    "columns.player.name", "display_name", "columns.player.teamId", "team_id")));
            context.register(ScanningApplication.class);
            context.refresh();
            assertTrue(context.getBeansOfType(EntityManager.class).isEmpty());
            var client = context.getBean(ReactorJSqlClient.class);
            var connection = new RecordingConnection();
            connection.reply("Alice");
            var player = PlayerTable.$;
            StepVerifier
                    .create(client.withConnection(connection,
                            bound -> bound.createQuery(player).select(player.name()).fetchOne()))
                    .expectNext("Alice").verifyComplete();
            var statement = connection.statements.getFirst();
            assertTrue(statement.contains("sports.players"), statement);
            assertTrue(statement.contains("display_name"), statement);
            StepVerifier.create(client.findById(JsonWrapper.class, 1L)).expectErrorSatisfies(
                    error -> assertSame(selected.failure, NestedExceptionUtils.getMostSpecificCause(error))).verify();
        }
    }

    @Test
    void bootFactoryIsUsedWithStrictTransactions() {
        try (var context = application(Map.of(
                "spring.r2dbc.url", "r2dbc:postgresql://test@localhost/example",
                "spring.r2dbc.pool.enabled", false,
                "jimmer.reactive.mutation-transaction-required", true))) {
            context.registerBean(ConnectionFactoryDecorator.class, () -> delegate -> selected);
            context.refresh();
            assertTrue(context.getBean(JimmerReactiveProperties.class).mutationTransactionRequired());
            assertSelected(context, selected);
        }
    }

    @Test
    void primaryApplicationFactoryIsUsedWithoutBootConnectionProperties() {
        try (var context = application(Map.of())) {
            var primary = new Factory("MySQL");
            context.registerBean("other", ConnectionFactory.class, () -> new Factory());
            context.registerBean("main", ConnectionFactory.class, () -> primary, bean -> bean.setPrimary(true));
            context.refresh();
            assertFalse(context.getBean(JimmerReactiveProperties.class).mutationTransactionRequired());
            assertEquals(MySqlDialect.class, SpringClientTestSupport.runtime(context).getDialect().getClass());
            assertSelected(context, primary);
        }
    }

    private static void assertSelected(AnnotationConfigApplicationContext context, Factory selected) {
        assertSame(selected, context.getBean(ConnectionFactory.class));
        assertTrue(context.getBeansOfType(ReactiveJSqlClient.class).isEmpty());
        var query = context.getBean(ReactorJSqlClient.class).findById(SysUser.class, 1L);
        StepVerifier.create(query)
                .expectErrorSatisfies(error -> assertSame(selected.failure, NestedExceptionUtils.getMostSpecificCause(error)))
                .verify();
    }

    @Test
    void infersDialectFromFactoryMetadataWithoutOpeningAConnection() {
        Map.of("PostgreSQL", R2dbcPostgresDialect.class, "MySQL", MySqlDialect.class,
                "MariaDB", MariaDbDialect.class, "Microsoft SQL Server", SqlServerDialect.class,
                "Oracle", OracleDialect.class, "H2", H2Dialect.class).forEach((name, dialect) -> {
                    var factory = new Factory(name);
                    try (var ctx = SpringClientTestSupport.application(factory)) {
                        assertEquals(dialect, SpringClientTestSupport.runtime(ctx).getDialect().getClass());
                        assertEquals(0, factory.borrows);
                    }
                });
    }

    @Test
    void explicitPostgresClassStillUsesItsDriverDialectOnANonPostgresFactory() {
        var factory = new Factory("MySQL");
        try (var ctx = SpringClientTestSupport.application(factory, "dialect", PostgresDialect.class.getName())) {
            assertEquals(R2dbcPostgresDialect.class, SpringClientTestSupport.runtime(ctx).getDialect().getClass());
            assertEquals(0, factory.borrows);
        }
    }

    @Test
    void neverAssumesPostgresForAnUnknownFactory() {
        var factory = new Factory("Unknown");
        var error = assertThrows(BeansException.class, () -> SpringClientTestSupport.application(factory));
        assertTrue(NestedExceptionUtils.getMostSpecificCause(error).getMessage().contains("Unknown R2DBC product"));
        assertEquals(0, factory.borrows);
    }

    @Test
    void backsOffWithoutAnUnambiguousConnectionFactory() {
        try (var context = application(Map.of("spring.autoconfigure.exclude", R2dbcAutoConfiguration.class.getName()))) {
            context.refresh();
            assertTrue(context.getBeansOfType(ReactorJSqlClient.class).isEmpty());
        }
        try (var context = application(Map.of())) {
            context.registerBean("first", ConnectionFactory.class, () -> new Factory());
            context.registerBean("second", ConnectionFactory.class, () -> new Factory());
            context.refresh();
            assertTrue(context.getBeansOfType(ReactorJSqlClient.class).isEmpty());
        }
    }

    @Test
    void respectsDisableSwitchAndApplicationClient() {
        try (var context = application(Map.of("jimmer.reactive.enabled", false))) {
            context.registerBean(ConnectionFactory.class, () -> selected);
            context.refresh();
            assertTrue(context.getBeansOfType(ReactorJSqlClient.class).isEmpty());
        }
        try (var context = application(Map.of())) {
            var custom = PostgresTestSupport.client(selected, true);
            context.registerBean(ConnectionFactory.class, () -> selected);
            context.registerBean("custom", ReactorJSqlClient.class, () -> custom);
            context.refresh();
            assertEquals(Map.of("custom", custom), context.getBeansOfType(ReactorJSqlClient.class));
        }
    }

    static final class Factory implements ConnectionFactory {
        final RuntimeException failure = new IllegalStateException("factory probe");

        private final String product;
        private int borrows;

        Factory() {
            this("PostgreSQL");
        }

        Factory(String product) {
            this.product = product;
        }

        @Override
        public Mono<Connection> create() {
            borrows++;
            return Mono.error(failure);
        }

        @Override
        public ConnectionFactoryMetadata getMetadata() {
            return () -> product;
        }
    }
}
