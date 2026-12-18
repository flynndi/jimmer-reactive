package io.github.flynndi.jimmer.reactive.quarkus.example.resource

import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.BookStore
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.by
import io.smallrye.mutiny.Uni
import jakarta.ws.rs.*
import jakarta.ws.rs.core.MediaType
import org.babyfish.jimmer.sql.kt.fetcher.newFetcher

@Path("/stores")
@Produces(MediaType.APPLICATION_JSON)
class BookStoreResource(private val sql: MutinyKSqlClient) {
    @GET
    @Path("/{id}")
    fun find(@PathParam("id") id: Long): Uni<BookStore?> =
        sql.findById(DETAIL, id).onItem().ifNull().failWith { NotFoundException() }

    companion object {
        private val DETAIL =
            newFetcher(BookStore::class).by {
                name()
                avgPrice()
                books {
                    name()
                    edition()
                    price()
                }
            }
    }
}
