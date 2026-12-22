package io.github.flynndi.jimmer.reactive.spring;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;

import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.*;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class AbstractBookWebFluxTest {

    private final Class<?> applicationClass;
    private ConfigurableApplicationContext app;
    private WebTestClient client;

    protected AbstractBookWebFluxTest(Class<?> applicationClass) {
        this.applicationClass = applicationClass;
    }

    @BeforeAll
    protected void start() {
        app = application(applicationClass).run();
        client = client(app);
    }

    @AfterAll
    protected void stop() {
        if (app != null)
            app.close();
    }

    public static SpringApplicationBuilder application(Class<?> type) {
        // The test classpath also contains independent SQL fixtures mapped to the same tables.
        var entities = EntityManager.fromResources(type.getClassLoader(),
                model -> model.getPackageName().equals(type.getPackageName() + ".entity"));
        return new SpringApplicationBuilder(type)
                .properties("server.address=127.0.0.1", "server.port=0")
                .initializers(ctx -> ctx.getBeanFactory().registerSingleton("entities", entities));
    }

    public static WebTestClient client(ConfigurableApplicationContext app) {
        return WebTestClient.bindToServer()
                .baseUrl("http://127.0.0.1:" + app.getEnvironment().getRequiredProperty("local.server.port"))
                .responseTimeout(Duration.ofSeconds(15)).build();
    }

    @Test
    protected void readsBookDetailsAndAuthors() {
        var book = get("/books/1");
        assertEquals("Learning GraphQL", book.get("name").stringValue());
        assertEquals("O'REILLY", book.at("/store/name").stringValue());
        assertFalse(book.has("authors"));
        var authors = get("/books/1/authors");
        assertEquals(2, authors.size());
        assertEquals("Eve", authors.at("/0/firstName").stringValue());
    }

    @Test
    protected void filtersAndPagesViews() {
        var page = get("/books?name=learning&minPrice=51&maxPrice=60&size=1");
        assertEquals(1, page.get("totalRowCount").intValue());
        assertEquals(2, page.at("/rows/0/edition").intValue());
        assertEquals(1, page.at("/rows/0/store/id").intValue());
        client.get().uri("/books?page=-1").exchange().expectStatus().isBadRequest();
        client.get().uri("/books?size=101").exchange().expectStatus().isBadRequest();
    }

    @Test
    protected void resolvesAveragePriceAndRecursiveChildren() {
        var store = get("/stores/1");
        assertEquals(52.5, store.get("avgPrice").doubleValue());
        assertEquals(2, store.get("books").size());
        assertEquals("Languages", get("/trees/1").at("/childNodes/0/childNodes/0/name").stringValue());
        for (String path : List.of("/books/999", "/stores/999", "/trees/999")) {
            client.get().uri(path).exchange().expectStatus().isNotFound();
        }
    }

    @Test
    protected void onlyReturnsActiveRolesForConfiguredUser() {
        var roles = get("/roles");
        assertEquals(1, roles.size());
        assertEquals("alice", roles.at("/0/userId").stringValue());
        assertEquals("admin", roles.at("/0/roleId").stringValue());
    }

    @Test
    protected void createsBookFromInputAndReadsCommittedDetail() {
        var created = json(client.post().uri("/books").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("""
                        {"id":7,"name":"New book","edition":1,"price":12.50,"storeId":2}
                        """).exchange());
        assertEquals("MANNING", created.at("/store/name").stringValue());
        assertEquals(created, get("/books/7"));
    }

    @Test
    protected void commitsUpdatesAndRollsBackFailedWrites() {
        verifyWrites(client);
    }

    static void verifyWrites(WebTestClient client) {
        client.get().uri("/books/8").exchange().expectStatus().isNotFound();
        var saved = json(client.post().uri("/books/8?name=Jimmer").exchange());
        assertEquals(8, saved.get("id").longValue());
        assertEquals("Jimmer", saved.get("name").stringValue());
        assertEquals(saved, json(client.get().uri("/books/8").exchange()));
        var updated = json(client.put().uri("/books/8").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("""
                        {"name":"Updated"}
                        """).exchange());
        assertEquals("Updated", updated.get("name").stringValue());
        assertEquals(1, updated.get("edition").intValue());
        assertEquals(updated, json(client.get().uri("/books/8").exchange()));
        client.post().uri("/books/9?name=discard&rollback=true").exchange().expectStatus().isEqualTo(409);
        client.get().uri("/books/9").exchange().expectStatus().isNotFound();
    }

    private JsonNode get(String path) {
        return json(client.get().uri(path).exchange());
    }

    private static JsonNode json(WebTestClient.ResponseSpec response) {
        var bytes = response.expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
                .expectBody().returnResult().getResponseBody();
        return JsonMapper.shared().readTree(bytes);
    }
}
