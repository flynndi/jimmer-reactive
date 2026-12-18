package io.github.flynndi.jimmer.reactive.spring.postgresdriver;

import static io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport.application;
import static io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport.start;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.boot.r2dbc.ConnectionFactoryDecorator;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.autoconfigure.JimmerReactiveProperties;
import io.github.flynndi.jimmer.reactive.spring.support.ProbeConnectionFactory;
import io.r2dbc.spi.ConnectionFactory;

class R2dbcStarterTest {

    @Test
    void bootProvidesR2dbcWithoutJdbcOrAWebServer() {
        try (var context = start("postgresql://test@localhost/example")) {
            assertNotNull(ReactiveJSqlClient.newBuilder());
            var factory = context.getBean(ConnectionFactory.class);
            assertSame(factory, context.getBean(DatabaseClient.class).getConnectionFactory());
            assertSame(factory, context.getBean(R2dbcTransactionManager.class).getConnectionFactory());
            for (String type : List.of("com.fasterxml.jackson.databind.ObjectMapper",
                    "tools.jackson.databind.json.JsonMapper",
                    "org.springframework.jdbc.core.JdbcTemplate", "org.postgresql.Driver",
                    "org.springframework.web.reactive.DispatcherHandler", "io.vertx.sqlclient.SqlClient",
                    "io.quarkus.runtime.Quarkus", "org.babyfish.jimmer.sql.kt.KSqlClient")) {
                assertThrows(ClassNotFoundException.class, () -> Class.forName(type, false, getClass().getClassLoader()), type);
            }
        }
    }

    @Test
    void bootFactoryIsUsedWithStrictTransactions() {
        var selected = new ProbeConnectionFactory();
        try (var context = application(Map.of(
                "spring.r2dbc.url", "r2dbc:postgresql://test@localhost/example",
                "spring.r2dbc.pool.enabled", false,
                "jimmer.reactive.mutation-transaction-required", true))) {
            context.registerBean(ConnectionFactoryDecorator.class, () -> delegate -> selected);
            context.refresh();
            assertTrue(context.getBean(JimmerReactiveProperties.class).mutationTransactionRequired());
            selected.assertSelected(context);
        }
    }
}
