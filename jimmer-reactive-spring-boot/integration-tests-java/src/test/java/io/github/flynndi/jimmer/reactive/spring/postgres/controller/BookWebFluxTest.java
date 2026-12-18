package io.github.flynndi.jimmer.reactive.spring.postgres.controller;

import io.github.flynndi.jimmer.reactive.spring.AbstractPostgresWebFluxTest;
import io.github.flynndi.jimmer.reactive.spring.example.BookApplication;

class BookWebFluxTest extends AbstractPostgresWebFluxTest {

    BookWebFluxTest() {
        super(BookApplication.class);
    }
}
