package io.github.flynndi.jimmer.reactive.spring.example.controller;

import java.math.BigDecimal;
import java.util.List;

import org.babyfish.jimmer.Page;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.example.entity.*;
import io.github.flynndi.jimmer.reactive.spring.example.entity.dto.BookDetailView;
import io.github.flynndi.jimmer.reactive.spring.example.entity.dto.BookInput;
import io.github.flynndi.jimmer.reactive.spring.example.service.BookService;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/books")
public class BookController {
    private final ReactorJSqlClient sql;
    private final BookService service;

    public BookController(ReactorJSqlClient sql, BookService service) {
        this.sql = sql;
        this.service = service;
    }

    @GetMapping("/{id}")
    public Mono<Book> find(@PathVariable long id) {
        return service.find(id).switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.NOT_FOUND)));
    }

    @GetMapping
    public Mono<Page<BookDetailView>> search(
            @RequestParam(required = false) String name,
            @RequestParam(required = false) BigDecimal minPrice,
            @RequestParam(required = false) BigDecimal maxPrice,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "10") int size) {
        if (page < 0 || size < 1 || size > 100) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Expected page >= 0 and size between 1 and 100");
        }
        var book = BookTable.$;
        return sql.createQuery(book)
                .where(book.name().ilikeIf(name), book.price().geIf(minPrice), book.price().leIf(maxPrice))
                .orderBy(book.id())
                .select(book.fetch(BookDetailView.class)).fetchPage(page, size);
    }

    @GetMapping("/{id}/authors")
    public Mono<List<Author>> authors(@PathVariable long id) {
        var author = AuthorTable.$;
        return sql.createQuery(author).where(author.asTableEx().books().id().eq(id))
                .orderBy(author.id()).select(author).execute();
    }

    @PostMapping
    public Mono<Book> create(@RequestBody BookInput input) {
        return service.create(input);
    }

    @PutMapping("/{id}")
    public Mono<Book> update(@PathVariable long id, @RequestBody Book input) {
        return service.update(id, input);
    }

    @PostMapping("/{id}")
    public Mono<Book> create(
            @PathVariable long id,
            @RequestParam String name,
            @RequestParam(defaultValue = "false") boolean rollback) {
        return service.create(id, name, rollback);
    }
}
