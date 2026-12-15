package io.github.flynndi.jimmer.reactive.spring.postgres;

import io.github.flynndi.jimmer.reactive.spring.AbstractBookWebFluxTest;
import io.github.flynndi.jimmer.reactive.spring.it.BookApplication;

class BookWebFluxTest extends AbstractBookWebFluxTest {

    BookWebFluxTest() {
        super(BookApplication.class);
    }
}
