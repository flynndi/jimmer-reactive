package io.github.flynndi.jimmer.reactive.spring.example.controller

import io.github.flynndi.jimmer.reactive.spring.ReactorKSqlClient
import io.github.flynndi.jimmer.reactive.spring.example.entity.*
import io.github.flynndi.jimmer.reactive.spring.example.entity.dto.BookDetailView
import io.github.flynndi.jimmer.reactive.spring.example.entity.dto.BookInput
import io.github.flynndi.jimmer.reactive.spring.example.service.BookService
import java.math.BigDecimal
import kotlinx.coroutines.reactor.awaitSingle
import org.babyfish.jimmer.Page
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.kt.ast.expression.`ge?`
import org.babyfish.jimmer.sql.kt.ast.expression.`ilike?`
import org.babyfish.jimmer.sql.kt.ast.expression.`le?`
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.*
import org.springframework.web.server.ResponseStatusException

@RestController
@RequestMapping("/books")
class BookController(private val sql: ReactorKSqlClient, private val service: BookService) {

    @GetMapping("/{id}")
    suspend fun find(@PathVariable("id") id: Long): Book =
        service.find(id) ?: throw ResponseStatusException(HttpStatus.NOT_FOUND)

    @GetMapping
    suspend fun search(
        @RequestParam("name", required = false) name: String?,
        @RequestParam("minPrice", required = false) minPrice: BigDecimal?,
        @RequestParam("maxPrice", required = false) maxPrice: BigDecimal?,
        @RequestParam("page", defaultValue = "0") page: Int,
        @RequestParam("size", defaultValue = "10") size: Int,
    ): Page<BookDetailView> {
        if (page < 0 || size !in 1..100) {
            throw ResponseStatusException(HttpStatus.BAD_REQUEST, "Expected page >= 0 and size between 1 and 100")
        }
        return sql.createQuery(Book::class) {
                where(table.name.`ilike?`(name), table.price.`ge?`(minPrice), table.price.`le?`(maxPrice))
                orderBy(table.id)
                select(table.fetch(BookDetailView::class))
            }
            .fetchPage(page, size)
            .awaitSingle()
    }

    @GetMapping("/{id}/authors")
    suspend fun authors(@PathVariable("id") id: Long): List<Author> =
        sql.executeQuery(Author::class) {
                where(table.asTableEx().books.id eq id)
                orderBy(table.id)
                select(table)
            }
            .awaitSingle()

    @PostMapping suspend fun create(@RequestBody input: BookInput): Book = service.create(input)

    @PutMapping("/{id}")
    suspend fun update(@PathVariable("id") id: Long, @RequestBody input: Book): Book = service.update(id, input)

    @PostMapping("/{id}")
    suspend fun save(
        @PathVariable("id") id: Long,
        @RequestParam("name") name: String,
        @RequestParam("rollback", defaultValue = "false") rollback: Boolean,
    ): Book = service.create(BookInput(id, name, 1, BigDecimal.ZERO), rollback)
}
