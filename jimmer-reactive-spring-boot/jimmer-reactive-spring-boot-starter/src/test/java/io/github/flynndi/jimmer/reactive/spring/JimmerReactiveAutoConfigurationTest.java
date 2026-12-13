package io.github.flynndi.jimmer.reactive.spring;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;

import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.pg.JsonWrapper;
import org.babyfish.jimmer.sql.model.placeholders.PlayerTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.r2dbc.ConnectionFactoryDecorator;
import org.springframework.boot.r2dbc.autoconfigure.R2dbcAutoConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.env.MapPropertySource;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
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
            assertSelected(context);
        }
    }

    @Test
    void primaryApplicationFactoryIsUsedWithoutBootConnectionProperties() {
        try (var context = application(Map.of())) {
            context.registerBean("other", ConnectionFactory.class, Factory::new);
            context.registerBean("main", ConnectionFactory.class, () -> selected, bean -> bean.setPrimary(true));
            context.refresh();
            assertFalse(context.getBean(JimmerReactiveProperties.class).mutationTransactionRequired());
            assertSelected(context);
        }
    }

    private void assertSelected(AnnotationConfigApplicationContext context) {
        assertSame(selected, context.getBean(ConnectionFactory.class));
        assertTrue(context.getBeansOfType(ReactiveJSqlClient.class).isEmpty());
        var query = context.getBean(ReactorJSqlClient.class).findById(SysUser.class, 1L);
        StepVerifier.create(query)
                .expectErrorSatisfies(error -> assertSame(selected.failure, NestedExceptionUtils.getMostSpecificCause(error)))
                .verify();
    }

    @Test
    void backsOffWithoutAnUnambiguousConnectionFactory() {
        try (var context = application(Map.of("spring.autoconfigure.exclude", R2dbcAutoConfiguration.class.getName()))) {
            context.refresh();
            assertTrue(context.getBeansOfType(ReactorJSqlClient.class).isEmpty());
        }
        try (var context = application(Map.of())) {
            context.registerBean("first", ConnectionFactory.class, Factory::new);
            context.registerBean("second", ConnectionFactory.class, Factory::new);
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

    private static AnnotationConfigApplicationContext application(Map<String, Object> properties) {
        var context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", properties));
        context.register(R2dbcStarterTest.Application.class);
        return context;
    }

    static final class Factory implements ConnectionFactory {
        final RuntimeException failure = new IllegalStateException("factory probe");

        @Override
        public Mono<Connection> create() {
            return Mono.error(failure);
        }

        @Override
        public ConnectionFactoryMetadata getMetadata() {
            return () -> "PostgreSQL";
        }
    }
}
