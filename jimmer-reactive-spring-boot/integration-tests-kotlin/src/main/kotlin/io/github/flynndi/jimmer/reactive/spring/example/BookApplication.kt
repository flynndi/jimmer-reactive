package io.github.flynndi.jimmer.reactive.spring.example

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication(proxyBeanMethods = false) class BookApplication

fun main(args: Array<String>) {
    runApplication<BookApplication>(*args)
}
