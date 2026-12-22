package io.github.flynndi.jimmer.reactive.quarkus.it.support

import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.kt.model.by
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.uni
import io.smallrye.mutiny.Uni
import jakarta.inject.Singleton
import jakarta.transaction.Transactional
import org.babyfish.jimmer.kt.new
import org.babyfish.jimmer.sql.ast.mutation.SaveMode
import org.junit.jupiter.api.Assertions.*

@Singleton
open class MixedBookWriter {
    @Transactional open fun <T> consume(work: () -> Uni<T>): Uni<T> = work()

    @Transactional open fun <T> write(sql: ReactiveKSqlClient, work: suspend ReactiveKSqlClient.() -> T): Uni<T> = sql.uni(work)

    @Transactional
    open fun writeBoth(kSql: MutinyKSqlClient, jSql: MutinyJSqlClient, rollback: RuntimeException): Uni<Void> {
        val first = new(Book::class).by { name = "Kotlin" }
        val second = new(Book::class).by { name = "Java" }
        return kSql
            .save(first) {
                setMode(SaveMode.INSERT_ONLY)
                setTransactionRequired(true)
            }
            .flatMap { jSql.findById(Book::class.java, it.modifiedEntity.id) }
            .flatMap { fromKotlin ->
                assertEquals("Kotlin", fromKotlin?.name)
                val session = requireNotNull(fromKotlin?.subtitle)
                jSql
                    .saveCommand(second)
                    .setMode(SaveMode.INSERT_ONLY)
                    .setTransactionRequired(true)
                    .execute()
                    .flatMap { kSql.findById(Book::class, it.modifiedEntity.id) }
                    .invoke { fromJava ->
                        assertEquals("Java", fromJava?.name)
                        assertEquals(session, fromJava?.subtitle)
                    }
            }
            .flatMap { Uni.createFrom().failure<Void>(rollback) }
    }
}
