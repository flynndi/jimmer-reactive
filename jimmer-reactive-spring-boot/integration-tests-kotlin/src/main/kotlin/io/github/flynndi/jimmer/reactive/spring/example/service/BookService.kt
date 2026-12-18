package io.github.flynndi.jimmer.reactive.spring.example.service

import io.github.flynndi.jimmer.reactive.spring.ReactorKSqlClient
import io.github.flynndi.jimmer.reactive.spring.example.entity.Book
import io.github.flynndi.jimmer.reactive.spring.example.entity.by
import io.github.flynndi.jimmer.reactive.spring.example.entity.dto.BookInput
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.babyfish.jimmer.kt.new
import org.babyfish.jimmer.sql.ast.mutation.SaveMode
import org.babyfish.jimmer.sql.kt.fetcher.newFetcher
import org.springframework.http.HttpStatus
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import org.springframework.web.server.ResponseStatusException

@Service
open class BookService(private val sql: ReactorKSqlClient) {

    open suspend fun find(id: Long): Book? = sql.findById(DETAIL, id).awaitSingleOrNull()

    @Transactional
    open suspend fun create(input: BookInput, rollback: Boolean = false): Book {
        val saved = sql.save(input, SaveMode.INSERT_ONLY).awaitSingle()
        if (rollback) throw ResponseStatusException(HttpStatus.CONFLICT)
        return sql.findOneById(DETAIL, saved.modifiedEntity.id).awaitSingle()
    }

    @Transactional
    open suspend fun update(id: Long, input: Book): Book {
        val book = new(Book::class).by(input) { this.id = id }
        sql.save(book, SaveMode.UPDATE_ONLY).awaitSingle()
        return sql.findOneById(DETAIL, id).awaitSingle()
    }

    companion object {
        private val DETAIL =
            newFetcher(Book::class).by {
                allScalarFields()
                store { name() }
            }
    }
}
