package io.github.flynndi.jimmer.reactive.quarkus.example.resource;

import jakarta.inject.Inject;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.*;
import io.smallrye.mutiny.Uni;

@Path("/stores")
@Produces(MediaType.APPLICATION_JSON)
public class BookStoreResource {
    @Inject
    MutinyJSqlClient sql;

    @GET
    @Path("/{id}")
    public Uni<BookStore> find(@PathParam("id") long id) {
        return sql.findById(BookStoreFetcher.$.name().avgPrice()
                .books(BookFetcher.$.name().edition().price()), id)
                .onItem().ifNull().failWith(NotFoundException::new);
    }
}
