package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;

import org.babyfish.jimmer.sql.model.DatabaseItem;
import org.babyfish.jimmer.sql.model.DatabaseItemDraft;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;
import io.quarkus.test.common.http.TestHTTPResource;
import io.smallrye.mutiny.Uni;
import tools.jackson.databind.json.JsonMapper;

class JacksonRestTest {

    @RegisterExtension
    static final QuarkusExtensionTest app = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClass(Items.class))
            .overrideConfigKey("quarkus.datasource.reactive", "false");

    @TestHTTPResource("/items")
    URI items;

    @Inject
    JsonMapper mapper;

    @Test
    void writesOnlyLoadedFields() throws Exception {
        assertResponse(HttpRequest.newBuilder(items).GET().build(), """
                {"id":2,"code":"item"}
                """);
    }

    @Test
    void readsAnEntityAndPreservesExplicitNull() throws Exception {
        var request = HttpRequest.newBuilder(items)
                .header("Content-Type", MediaType.APPLICATION_JSON)
                .POST(HttpRequest.BodyPublishers.ofString("""
                        {"code":"new","enabled":null}
                        """)).build();
        assertResponse(request, """
                {"id":3,"code":"new","enabled":null}
                """);
    }

    private void assertResponse(HttpRequest request, String expected) throws Exception {
        try (var http = HttpClient.newHttpClient()) {
            var response = http.send(request, HttpResponse.BodyHandlers.ofString());
            assertEquals(200, response.statusCode(), response::body);
            assertEquals(mapper.readTree(expected), mapper.readTree(response.body()));
        }
    }

    @Path("/items")
    @Produces(MediaType.APPLICATION_JSON)
    public static class Items {
        @GET
        public Uni<DatabaseItem> get() {
            return Uni.createFrom().item(DatabaseItemDraft.$.produce(d -> d.setId(2L).setCode("item")));
        }

        @POST
        @Consumes(MediaType.APPLICATION_JSON)
        public Uni<DatabaseItem> post(DatabaseItem item) {
            return Uni.createFrom().item(DatabaseItemDraft.$.produce(item, d -> d.setId(3L)));
        }
    }
}
