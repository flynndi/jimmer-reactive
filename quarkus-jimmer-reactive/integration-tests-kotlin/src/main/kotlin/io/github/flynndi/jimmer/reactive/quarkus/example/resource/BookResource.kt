package io.github.flynndi.jimmer.reactive.quarkus.example.resource

import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.*
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.dto.BookDetailView
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.dto.BookInput
import io.github.flynndi.jimmer.reactive.quarkus.example.service.BookService
import io.smallrye.mutiny.Uni
import jakarta.ws.rs.*
import jakarta.ws.rs.core.MediaType
import java.math.BigDecimal
import org.babyfish.jimmer.Page
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.kt.ast.expression.`ge?`
import org.babyfish.jimmer.sql.kt.ast.expression.`ilike?`
import org.babyfish.jimmer.sql.kt.ast.expression.`le?`

@Path("/books")
@Produces(MediaType.APPLICATION_JSON)
class BookResource(private val sql: MutinyKSqlClient, private val service: BookService) {

    @GET
    @Path("/{id}")
    fun find(@PathParam("id") id: Long): Uni<Book?> {
        return service.find(id).onItem().ifNull().failWith { NotFoundException() }
    }

    @GET
    fun search(
        @QueryParam("name") name: String?,
        @QueryParam("minPrice") minPrice: BigDecimal?,
        @QueryParam("maxPrice") maxPrice: BigDecimal?,
        @QueryParam("page") @DefaultValue("0") page: Int,
        @QueryParam("size") @DefaultValue("10") size: Int,
    ): Uni<Page<BookDetailView>> {
        if (page < 0 || size !in 1..100) {
            throw BadRequestException("Expected page >= 0 and size between 1 and 100")
        }
        return sql.createQuery(Book::class) {
                where(table.name.`ilike?`(name), table.price.`ge?`(minPrice), table.price.`le?`(maxPrice))
                orderBy(table.id)
                select(table.fetch(BookDetailView::class))
            }
            .fetchPage(page, size)
    }

    @GET
    @Path("/{id}/authors")
    fun authors(@PathParam("id") id: Long): Uni<List<Author>> {
        return sql.executeQuery(Author::class) {
            where(table.asTableEx().books.id eq id)
            orderBy(table.id)
            select(table)
        }
    }

    @POST
    @Consumes(MediaType.APPLICATION_JSON)
    fun create(input: BookInput): Uni<Book> {
        return service.create(input)
    }
}
