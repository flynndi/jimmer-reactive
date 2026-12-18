package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import static io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport.application;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;

import org.babyfish.jimmer.sql.dialect.*;
import org.babyfish.jimmer.sql.model.pg.JsonWrapper;
import org.babyfish.jimmer.sql.model.placeholders.PlayerTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.BeansException;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.r2dbc.autoconfigure.R2dbcAutoConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.env.MapPropertySource;
import org.springframework.util.ClassUtils;

import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcPostgresDialect;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.support.ProbeConnectionFactory;
import io.github.flynndi.jimmer.reactive.spring.support.RecordingConnection;
import io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport;
import io.r2dbc.spi.ConnectionFactory;
import reactor.test.StepVerifier;

class JimmerReactiveAutoConfigurationTest {

    private final ProbeConnectionFactory selected = new ProbeConnectionFactory();

    @EnableAutoConfiguration
    static class ScanningApplication {
    }

    @Test
    void scansSerializedPropertiesWithoutAnEntityManagerBean() {
        var loader = getClass().getClassLoader();
        assertFalse(ClassUtils.isPresent("io.r2dbc.postgresql.PostgresqlConnectionFactory", loader));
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
    void primaryApplicationFactoryIsUsedWithoutBootConnectionProperties() {
        try (var context = application(Map.of())) {
            var primary = new ProbeConnectionFactory("MySQL");
            context.registerBean("other", ConnectionFactory.class, () -> new ProbeConnectionFactory());
            context.registerBean("main", ConnectionFactory.class, () -> primary, bean -> bean.setPrimary(true));
            context.refresh();
            assertFalse(context.getBean(JimmerReactiveProperties.class).mutationTransactionRequired());
            assertEquals(MySqlDialect.class, SpringClientTestSupport.runtime(context).getDialect().getClass());
            primary.assertSelected(context);
        }
    }

    @Test
    void infersDialectFromFactoryMetadataWithoutOpeningAConnection() {
        Map.of("PostgreSQL", R2dbcPostgresDialect.class, "MySQL", MySqlDialect.class,
                "MariaDB", MariaDbDialect.class, "Microsoft SQL Server", SqlServerDialect.class,
                "Oracle", OracleDialect.class, "H2", H2Dialect.class).forEach((name, dialect) -> {
                    var factory = new ProbeConnectionFactory(name);
                    try (var ctx = SpringClientTestSupport.application(factory)) {
                        assertEquals(dialect, SpringClientTestSupport.runtime(ctx).getDialect().getClass());
                        assertEquals(0, factory.borrows);
                    }
                });
    }

    @Test
    void explicitPostgresClassStillUsesItsDriverDialectOnANonPostgresFactory() {
        var factory = new ProbeConnectionFactory("MySQL");
        try (var ctx = SpringClientTestSupport.application(factory, "dialect", PostgresDialect.class.getName())) {
            assertEquals(R2dbcPostgresDialect.class, SpringClientTestSupport.runtime(ctx).getDialect().getClass());
            assertEquals(0, factory.borrows);
        }
    }

    @Test
    void neverAssumesPostgresForAnUnknownFactory() {
        var factory = new ProbeConnectionFactory("Unknown");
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
            context.registerBean("first", ConnectionFactory.class, () -> new ProbeConnectionFactory());
            context.registerBean("second", ConnectionFactory.class, () -> new ProbeConnectionFactory());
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
}
