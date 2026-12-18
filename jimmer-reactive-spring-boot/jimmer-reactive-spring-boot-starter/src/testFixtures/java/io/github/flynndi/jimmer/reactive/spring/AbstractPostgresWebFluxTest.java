package io.github.flynndi.jimmer.reactive.spring;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.junit.jupiter.api.Test;

import io.r2dbc.spi.ConnectionFactory;

public abstract class AbstractPostgresWebFluxTest extends SpringPostgresTestSupport {

    private final Class<?> applicationClass;

    protected AbstractPostgresWebFluxTest(Class<?> applicationClass) {
        this.applicationClass = applicationClass;
    }

    @Test
    protected void readsCommittedBooksAndRollsBackFailedRequests() {
        try (var app = AbstractBookWebFluxTest.application(applicationClass)
                .initializers(ctx -> ctx.getBeanFactory().registerSingleton("connectionFactory", factory))
                .run("--spring.sql.init.mode=always")) {
            assertSame(factory, app.getBean(ConnectionFactory.class));
            AbstractBookWebFluxTest.verifyWrites(AbstractBookWebFluxTest.client(app));
            assertEquals(List.of("Updated"), await(db.sql("select name from book where id in (8,9)")
                    .mapValue(String.class).all().collectList()));
            for (String type : List.of(
                    "org.babyfish.jimmer.sql.JSqlClient", "org.springframework.jdbc.core.JdbcTemplate",
                    "org.postgresql.Driver", "io.quarkus.runtime.Quarkus", "io.vertx.sqlclient.SqlClient",
                    "io.smallrye.mutiny.Uni")) {
                assertThrows(ClassNotFoundException.class, () -> Class.forName(type, false, getClass().getClassLoader()), type);
            }
        }
    }
}
