package io.github.flynndi.jimmer.reactive.quarkus.example.service

import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.Book
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.by
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.dto.BookInput
import io.smallrye.mutiny.Uni
import jakarta.enterprise.context.ApplicationScoped
import jakarta.transaction.Transactional
import org.babyfish.jimmer.sql.ast.mutation.SaveMode
import org.babyfish.jimmer.sql.kt.fetcher.newFetcher

@ApplicationScoped
class BookService(private val sql: MutinyKSqlClient) {

    fun find(id: Long): Uni<Book?> = sql.findById(DETAIL, id)

    @Transactional
    fun create(input: BookInput): Uni<Book> =
        sql.saveCommand(input.toEntity(), SaveMode.INSERT_ONLY).execute().chain { saved ->
            sql.findOneById(DETAIL, saved.modifiedEntity.id)
        }

    companion object {
        private val DETAIL =
            newFetcher(Book::class).by {
                allScalarFields()
                store { name() }
            }
    }
}
