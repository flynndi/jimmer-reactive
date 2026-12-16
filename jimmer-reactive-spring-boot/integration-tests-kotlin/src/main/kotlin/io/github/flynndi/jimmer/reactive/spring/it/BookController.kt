package io.github.flynndi.jimmer.reactive.spring.it

import io.github.flynndi.jimmer.reactive.spring.ReactorKSqlClient
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.babyfish.jimmer.kt.new
import org.babyfish.jimmer.sql.ast.mutation.SaveMode
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.springframework.http.HttpStatus
import org.springframework.transaction.annotation.Transactional
import org.springframework.web.bind.annotation.*
import org.springframework.web.server.ResponseStatusException

@RestController
@RequestMapping("/books/{id}")
open class BookController(private val sql: ReactorKSqlClient) {

    @GetMapping
    open suspend fun find(@PathVariable("id") id: Long): Book =
        sql.createQuery(Book::class) {
                where(table.id eq id)
                select(table.fetchBy { name() })
            }
            .fetchOneOrNull()
            .awaitSingleOrNull() ?: throw ResponseStatusException(HttpStatus.NOT_FOUND)

    @Transactional
    @PutMapping
    open suspend fun update(@PathVariable("id") id: Long, @RequestBody input: Book): Book {
        val book = new(Book::class).by(input) { this.id = id }
        return sql.save(book, SaveMode.UPDATE_ONLY).awaitSingle().modifiedEntity
    }

    @Transactional
    @PostMapping
    open suspend fun save(
        @PathVariable("id") id: Long,
        @RequestParam("name") name: String,
        @RequestParam("rollback", defaultValue = "false") rollback: Boolean,
    ): Book {
        val book =
            new(Book::class).by {
                this.id = id
                this.name = name
            }
        val saved = sql.save(book, SaveMode.INSERT_ONLY).awaitSingle()
        if (rollback) throw ResponseStatusException(HttpStatus.CONFLICT)
        return saved.modifiedEntity
    }
}
