package io.github.flynndi.jimmer.reactive.quarkus.it.fixture;

import static org.junit.jupiter.api.Assertions.*;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.junit.jupiter.api.Test;

import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTestProfile;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

public abstract class AbstractJimmerHttpTest {

    public static class Example implements QuarkusTestProfile {
        @Override
        public String getConfigProfile() {
            return "example";
        }
    }

    @TestHTTPResource
    URI root;

    @Test
    protected void loadsTheBookAndItsAuthors() throws Exception {
        var book = get("/books/1");
        assertEquals("Learning GraphQL", book.get("name").stringValue());
        assertEquals("O'REILLY", book.at("/store/name").stringValue());
        assertFalse(book.has("authors"));
        var authors = get("/books/1/authors");
        assertEquals(2, authors.size());
        assertEquals("Eve", authors.at("/0/firstName").stringValue());
    }

    @Test
    protected void filtersAndPagesViews() throws Exception {
        var page = get("/books?name=learning&minPrice=51&maxPrice=60&size=1");
        assertEquals(1, page.get("totalRowCount").intValue());
        assertEquals(2, page.at("/rows/0/edition").intValue());
        assertEquals(1, page.at("/rows/0/store/id").intValue());
    }

    @Test
    protected void resolvesTheAverageAndLoadsChildren() throws Exception {
        var store = get("/stores/1");
        assertEquals(52.5, store.get("avgPrice").doubleValue());
        assertEquals(2, store.get("books").size());
        assertEquals("Languages", get("/trees/1").at("/childNodes/0/childNodes/0/name").stringValue());
    }

    @Test
    protected void onlyReturnsTheConfiguredUsersActiveRoles() throws Exception {
        var roles = get("/roles");
        assertEquals(1, roles.size());
        assertEquals("alice", roles.at("/0/userId").stringValue());
        assertEquals("admin", roles.at("/0/roleId").stringValue());
    }

    @Test
    protected void commitsTheBookBeforeTheNextRequest() throws Exception {
        var created = send(HttpRequest.newBuilder(root.resolve("/books"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("""
                        {"id":7,"name":"New book","edition":1,"price":12.50,"storeId":2}
                        """)).build());
        assertEquals("MANNING", created.at("/store/name").stringValue());
        assertEquals(created, get("/books/7"));
    }

    @Test
    protected void rejectsInvalidPagesAndMissingIds() throws Exception {
        assertStatus(400, "/books?page=-1");
        assertStatus(400, "/books?size=101");
        assertStatus(404, "/books/999");
        assertStatus(404, "/stores/999");
        assertStatus(404, "/trees/999");
    }

    protected JsonNode get(String path) throws Exception {
        return send(HttpRequest.newBuilder(root.resolve(path)).GET().build());
    }

    protected void assertStatus(int expected, String path) throws Exception {
        send(HttpRequest.newBuilder(root.resolve(path)).GET().build(), expected);
    }

    private static JsonNode send(HttpRequest request) throws Exception {
        return JsonMapper.shared().readTree(send(request, 200));
    }

    private static String send(HttpRequest request, int expected) throws Exception {
        try (var client = HttpClient.newHttpClient()) {
            var response = client.send(request, HttpResponse.BodyHandlers.ofString());
            assertEquals(expected, response.statusCode(), response::body);
            return response.body();
        }
    }
}
