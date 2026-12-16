package io.github.flynndi.jimmer.reactive.spring;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;

import io.r2dbc.spi.ConnectionFactory;
import tools.jackson.databind.json.JsonMapper;

public abstract class AbstractBookWebFluxTest extends SpringPostgresTestSupport {

    private final Class<?> applicationClass;

    protected AbstractBookWebFluxTest(Class<?> applicationClass) {
        this.applicationClass = applicationClass;
    }

    @Test
    protected void readsCommittedBooksAndRollsBackFailedRequests() {
        await(db.sql("create table book(id bigint primary key, name text not null)").then());
        try (var app = new SpringApplicationBuilder(applicationClass)
                .initializers(ctx -> ctx.getBeanFactory().registerSingleton("connectionFactory", factory))
                .run("--server.address=127.0.0.1", "--server.port=0")) {
            assertSame(factory, app.getBean(ConnectionFactory.class));
            var mapper = app.getBean(JsonMapper.class);
            var client = WebTestClient.bindToServer()
                    .baseUrl("http://127.0.0.1:" + app.getEnvironment().getRequiredProperty("local.server.port"))
                    .responseTimeout(Duration.ofSeconds(15))
                    .build();

            var expected = mapper.readTree("""
                    {"id":1,"name":"Jimmer"}
                    """);
            client.get().uri("/books/1").exchange().expectStatus().isNotFound();
            var saved = json(client.post().uri("/books/1?name=Jimmer").exchange());
            assertEquals(expected, mapper.readTree(saved));
            assertEquals(expected, mapper.readTree(json(client.get().uri("/books/1").exchange())));

            // Use raw JSON to exercise the application's own WebFlux decoder and encoder.
            var updated = json(client.put().uri("/books/1").contentType(MediaType.APPLICATION_JSON)
                    .bodyValue("""
                            {"name":"Updated"}
                            """).exchange());
            assertEquals(mapper.readTree("""
                    {"id":1,"name":"Updated"}
                    """), mapper.readTree(updated));

            client.post().uri("/books/2?name=discard&rollback=true").exchange().expectStatus().isEqualTo(409);
            client.get().uri("/books/2").exchange().expectStatus().isNotFound();
            assertEquals(List.of("Updated"), await(db.sql("select name from book")
                    .mapValue(String.class).all().collectList()));

            for (String type : List.of(
                    "org.babyfish.jimmer.sql.JSqlClient", "org.springframework.jdbc.core.JdbcTemplate",
                    "org.postgresql.Driver", "io.quarkus.runtime.Quarkus", "io.vertx.sqlclient.SqlClient",
                    "io.smallrye.mutiny.Uni")) {
                assertThrows(ClassNotFoundException.class, () -> Class.forName(type, false, getClass().getClassLoader()), type);
            }
        }
    }

    private static byte[] json(WebTestClient.ResponseSpec response) {
        return response.expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
                .expectBody().returnResult().getResponseBody();
    }
}
