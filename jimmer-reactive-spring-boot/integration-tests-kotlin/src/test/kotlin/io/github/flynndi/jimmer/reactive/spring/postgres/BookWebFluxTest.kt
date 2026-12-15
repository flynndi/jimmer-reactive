package io.github.flynndi.jimmer.reactive.spring.postgres

import io.github.flynndi.jimmer.reactive.spring.AbstractBookWebFluxTest
import io.github.flynndi.jimmer.reactive.spring.it.BookApplication

internal class BookWebFluxTest : AbstractBookWebFluxTest(BookApplication::class.java)
