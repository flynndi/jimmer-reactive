package io.github.flynndi.jimmer.reactive.spring.example.service;

import java.math.BigDecimal;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.example.entity.Book;
import io.github.flynndi.jimmer.reactive.spring.example.entity.BookDraft;
import io.github.flynndi.jimmer.reactive.spring.example.entity.BookFetcher;
import io.github.flynndi.jimmer.reactive.spring.example.entity.BookStoreFetcher;
import io.github.flynndi.jimmer.reactive.spring.example.entity.dto.BookInput;
import reactor.core.publisher.Mono;

@Service
public class BookService {
    private static final BookFetcher DETAIL = BookFetcher.$.allScalarFields().store(BookStoreFetcher.$.name());

    private final ReactorJSqlClient sql;

    public BookService(ReactorJSqlClient sql) {
        this.sql = sql;
    }

    public Mono<Book> find(long id) {
        return sql.findById(DETAIL, id);
    }

    @Transactional
    public Mono<Book> create(BookInput input) {
        return save(input.toEntity(), SaveMode.INSERT_ONLY);
    }

    @Transactional
    public Mono<Book> update(long id, Book input) {
        return save(BookDraft.$.produce(input, draft -> draft.setId(id)), SaveMode.UPDATE_ONLY);
    }

    @Transactional
    public Mono<Book> create(long id, String name, boolean rollback) {
        Book book = BookDraft.$.produce(draft -> draft.setId(id).setName(name).setEdition(1).setPrice(BigDecimal.ZERO));
        var saved = save(book, SaveMode.INSERT_ONLY);
        return rollback ? saved.then(Mono.error(() -> new ResponseStatusException(HttpStatus.CONFLICT))) : saved;
    }

    private Mono<Book> save(Book book, SaveMode mode) {
        return sql.saveCommand(book).setMode(mode).execute()
                .flatMap(saved -> sql.findOneById(DETAIL, saved.getModifiedEntity().id()));
    }
}
