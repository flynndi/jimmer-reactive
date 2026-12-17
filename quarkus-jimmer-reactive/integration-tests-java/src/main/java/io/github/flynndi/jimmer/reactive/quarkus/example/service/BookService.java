package io.github.flynndi.jimmer.reactive.quarkus.example.service;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.Book;
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.BookFetcher;
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.BookStoreFetcher;
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.dto.BookInput;
import io.smallrye.mutiny.Uni;

@ApplicationScoped
public class BookService {
    private static final BookFetcher DETAIL = BookFetcher.$.allScalarFields().store(BookStoreFetcher.$.name());

    @Inject
    MutinyJSqlClient sql;

    public Uni<Book> find(long id) {
        return sql.findById(DETAIL, id);
    }

    @Transactional
    public Uni<Book> create(BookInput input) {
        return sql.saveCommand(input.toEntity()).setMode(SaveMode.INSERT_ONLY).execute()
                .chain(saved -> sql.findOneById(DETAIL, saved.getModifiedEntity().id()));
    }
}
