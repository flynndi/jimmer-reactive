package io.github.flynndi.jimmer.reactive.spring.it

import org.babyfish.jimmer.jackson.v3.ImmutableModuleV3
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Import

@SpringBootApplication(proxyBeanMethods = false) @Import(ImmutableModuleV3::class) class BookApplication

fun main(args: Array<String>) {
    runApplication<BookApplication>(*args)
}
