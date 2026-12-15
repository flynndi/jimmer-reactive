package io.github.flynndi.jimmer.reactive.quarkus.it

import io.github.flynndi.jimmer.reactive.*
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
import io.github.flynndi.jimmer.reactive.kt.model.*
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.smallrye.mutiny.Uni
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletableFuture.completedFuture
import kotlinx.coroutines.runBlocking
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class MutinyKQueryTest {

    @Test
    fun implicitSubQueryUsesTheSameSqlAndOnlyAcquiresOnSubscription() = runBlocking {
        val statements = mutableListOf<Pair<String, List<Any?>>>()
        val connection =
            object : ReactiveConnection {
                override fun isTransactionActive() = false

                override fun select(sql: String, args: List<Any?>): CompletableFuture<ReactiveResultSet> {
                    statements += sql to args.toList()
                    return completedFuture(ReactiveResultSet(listOf(ReactiveResultSet.Row { 10L })))
                }
            }
        var borrows = 0
        var releases = 0
        val manager =
            ReactiveConnectionManager.of(
                {
                    borrows++
                    completedFuture(connection)
                },
                {
                    releases++
                    completedFuture(null)
                },
            )
        val java = ReactiveJSqlClient.newBuilder().setConnectionManager(manager).build()
        val mutiny = MutinyKSqlClient(MutinyJSqlClient(java))
        val pending: Uni<List<Long>> =
            mutiny.executeQuery(BookStore::class, limit = 5) {
                where(table.books { name eq "Jimmer" })
                select(table.id)
            }
        assertEquals(0, borrows)
        repeat(2) { assertEquals(listOf(10L), pending.await().atMost(Duration.ofSeconds(5))) }
        assertEquals(2, borrows)
        assertEquals(2, releases)
        val values: List<Long> =
            ReactiveKSqlClient(java).executeQuery(BookStore::class, limit = 5) {
                where(table.books { name eq "Jimmer" })
                select(table.id)
            }
        assertEquals(listOf(10L), values)
        assertEquals(3, statements.size)
        assertEquals(1, statements.distinct().size)
        assertEquals(listOf("Jimmer", 5), statements.first().second)
    }
}
