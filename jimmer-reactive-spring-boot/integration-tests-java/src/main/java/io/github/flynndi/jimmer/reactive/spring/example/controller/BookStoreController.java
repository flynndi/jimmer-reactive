package io.github.flynndi.jimmer.reactive.spring.example.controller;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.example.entity.*;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/stores")
public class BookStoreController {
    private final ReactorJSqlClient sql;

    public BookStoreController(ReactorJSqlClient sql) {
        this.sql = sql;
    }

    @GetMapping("/{id}")
    public Mono<BookStore> find(@PathVariable long id) {
        return sql.findById(BookStoreFetcher.$.name().avgPrice()
                .books(BookFetcher.$.name().edition().price()), id)
                .switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.NOT_FOUND)));
    }
}
