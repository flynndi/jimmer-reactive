package io.github.flynndi.jimmer.reactive.spring.postgres.controller

import io.github.flynndi.jimmer.reactive.spring.AbstractPostgresWebFluxTest
import io.github.flynndi.jimmer.reactive.spring.example.BookApplication

internal class BookWebFluxTest : AbstractPostgresWebFluxTest(BookApplication::class.java)
