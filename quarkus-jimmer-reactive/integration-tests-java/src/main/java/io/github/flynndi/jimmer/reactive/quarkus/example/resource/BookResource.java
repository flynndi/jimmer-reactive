package io.github.flynndi.jimmer.reactive.quarkus.example.resource;

import java.math.BigDecimal;
import java.util.List;

import jakarta.inject.Inject;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;

import org.babyfish.jimmer.Page;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.*;
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.dto.BookDetailView;
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.dto.BookInput;
import io.github.flynndi.jimmer.reactive.quarkus.example.service.BookService;
import io.smallrye.mutiny.Uni;

@Path("/books")
@Produces(MediaType.APPLICATION_JSON)
public class BookResource {
    @Inject
    MutinyJSqlClient sql;

    @Inject
    BookService service;

    @GET
    @Path("/{id}")
    public Uni<Book> find(@PathParam("id") long id) {
        return service.find(id)
                .onItem().ifNull().failWith(NotFoundException::new);
    }

    @GET
    public Uni<Page<BookDetailView>> search(@QueryParam("name") String name,
            @QueryParam("minPrice") BigDecimal minPrice, @QueryParam("maxPrice") BigDecimal maxPrice,
            @QueryParam("page") @DefaultValue("0") int page, @QueryParam("size") @DefaultValue("10") int size) {
        if (page < 0 || size < 1 || size > 100) {
            throw new BadRequestException("Expected page >= 0 and size between 1 and 100");
        }
        var book = BookTable.$;
        return sql.createQuery(book)
                .where(book.name().ilikeIf(name), book.price().geIf(minPrice), book.price().leIf(maxPrice))
                .orderBy(book.id())
                .select(book.fetch(BookDetailView.class)).fetchPage(page, size);
    }

    @GET
    @Path("/{id}/authors")
    public Uni<List<Author>> authors(@PathParam("id") long id) {
        var author = AuthorTable.$;
        return sql.createQuery(author).where(author.asTableEx().books().id().eq(id))
                .orderBy(author.id()).select(author).execute();
    }

    @POST
    @Consumes(MediaType.APPLICATION_JSON)
    public Uni<Book> create(BookInput input) {
        return service.create(input);
    }
}
