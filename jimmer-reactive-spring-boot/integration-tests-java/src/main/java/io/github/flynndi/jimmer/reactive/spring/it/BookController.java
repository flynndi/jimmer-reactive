package io.github.flynndi.jimmer.reactive.spring.it;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/books/{id}")
public class BookController {

    private final ReactorJSqlClient sql;

    public BookController(ReactorJSqlClient sql) {
        this.sql = sql;
    }

    @GetMapping
    public Mono<Book> find(@PathVariable long id) {
        var book = BookTable.$;
        return sql.createQuery(book)
                .where(book.id().eq(id))
                .select(book.fetch(BookFetcher.$.name()))
                .fetchOneOrNull()
                .switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.NOT_FOUND)));
    }

    @Transactional
    @PutMapping
    public Mono<Book> update(@PathVariable long id, @RequestBody Book input) {
        var book = BookDraft.$.produce(input, draft -> draft.setId(id));
        return sql.saveCommand(book).setMode(SaveMode.UPDATE_ONLY).execute().map(saved -> saved.getModifiedEntity());
    }

    @Transactional
    @PostMapping
    public Mono<Book> save(
            @PathVariable long id,
            @RequestParam String name,
            @RequestParam(defaultValue = "false") boolean rollback) {
        Book book = BookDraft.$.produce(draft -> draft.setId(id).setName(name));
        return sql.saveCommand(book).setMode(SaveMode.INSERT_ONLY).execute().map(saved -> {
            if (rollback)
                throw new ResponseStatusException(HttpStatus.CONFLICT);
            return saved.getModifiedEntity();
        });
    }
}
