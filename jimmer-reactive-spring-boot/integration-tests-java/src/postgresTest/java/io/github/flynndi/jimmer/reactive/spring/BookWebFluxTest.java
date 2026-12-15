package io.github.flynndi.jimmer.reactive.spring;

import io.github.flynndi.jimmer.reactive.spring.it.BookApplication;

class BookWebFluxTest extends AbstractBookWebFluxTest {

    BookWebFluxTest() {
        super(BookApplication.class);
    }
}
