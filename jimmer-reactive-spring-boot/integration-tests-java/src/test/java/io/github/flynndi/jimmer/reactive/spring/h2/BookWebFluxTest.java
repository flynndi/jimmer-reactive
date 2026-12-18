package io.github.flynndi.jimmer.reactive.spring.h2;

import io.github.flynndi.jimmer.reactive.spring.AbstractBookWebFluxTest;
import io.github.flynndi.jimmer.reactive.spring.example.BookApplication;

class BookWebFluxTest extends AbstractBookWebFluxTest {

    BookWebFluxTest() {
        super(BookApplication.class);
    }
}
