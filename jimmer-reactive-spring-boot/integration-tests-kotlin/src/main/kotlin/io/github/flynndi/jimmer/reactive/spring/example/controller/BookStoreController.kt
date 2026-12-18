package io.github.flynndi.jimmer.reactive.spring.example.controller

import io.github.flynndi.jimmer.reactive.spring.ReactorKSqlClient
import io.github.flynndi.jimmer.reactive.spring.example.entity.BookStore
import io.github.flynndi.jimmer.reactive.spring.example.entity.by
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.babyfish.jimmer.sql.kt.fetcher.newFetcher
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.*
import org.springframework.web.server.ResponseStatusException

@RestController
class BookStoreController(private val sql: ReactorKSqlClient) {
    @GetMapping("/stores/{id}")
    suspend fun find(@PathVariable("id") id: Long): BookStore =
        sql.findById(DETAIL, id).awaitSingleOrNull() ?: throw ResponseStatusException(HttpStatus.NOT_FOUND)

    companion object {
        private val DETAIL =
            newFetcher(BookStore::class).by {
                name()
                avgPrice()
                books {
                    name()
                    edition()
                    price()
                }
            }
    }
}
