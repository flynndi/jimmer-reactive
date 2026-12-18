package io.github.flynndi.jimmer.reactive.quarkus.it.mutiny

import io.github.flynndi.jimmer.reactive.*
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
import io.github.flynndi.jimmer.reactive.kt.model.*
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.it.config.testEntities
import io.smallrye.mutiny.Uni
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletableFuture.completedFuture
import kotlinx.coroutines.runBlocking
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class MutinyKQueryTest {

    private var borrows = 0
    private var releases = 0
    private val statements = mutableListOf<Pair<String, List<Any?>>>()
    private val bindings
        get() = statements.map { it.second }

    private fun client(result: (Int) -> CompletableFuture<ReactiveResultSet>): ReactiveJSqlClient {
        val connection =
            object : ReactiveConnection {
                override fun isTransactionActive() = false

                override fun select(sql: String, args: List<Any?>): CompletableFuture<ReactiveResultSet> {
                    statements += sql to args.toList()
                    return result(statements.size)
                }
            }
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
        return ReactiveJSqlClient.newBuilder().setEntityManager(testEntities()).setConnectionManager(manager).build()
    }

    @Test
    fun implicitSubQueryUsesTheSameSqlAndOnlyAcquiresOnSubscription() = runBlocking {
        val java = client { completedFuture(ReactiveResultSet(listOf(ReactiveResultSet.Row { 10L }))) }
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

    @Test
    fun cancellationDrainsTheFirstAssociationBatchAndSkipsTheNext() {
        val stores = listOf(1L, 2L, 3L).map { id -> ReactiveResultSet.Row { id } }
        val firstBatch = CompletableFuture<ReactiveResultSet>()
        val java = client { index ->
            when (index) {
                1 -> completedFuture(ReactiveResultSet(stores))
                2 -> firstBatch
                else -> error("Unexpected query after cancellation")
            }
        }
        val client = MutinyKSqlClient(MutinyJSqlClient(java))
        var signals = 0
        val query =
            client
                .executeQuery(BookStore::class) {
                    select(
                        table.fetchBy {
                            books({ batch(2) }) { name() }
                        }
                    )
                }
                .chain { _ ->
                    signals++
                    client.executeDelete(BookStore::class) {}
                }
                .subscribe()
                .with({ signals++ }, { signals++ })
        assertEquals(listOf(emptyList(), listOf(1L, 2L)), bindings)
        query.cancel()
        assertFalse(firstBatch.isDone)
        assertEquals(0, releases)

        var reads = 0
        val book = ReactiveResultSet.Row {
            reads++
            1L
        }
        assertTrue(firstBatch.complete(ReactiveResultSet(listOf(book))))
        assertEquals(0, signals)
        assertEquals(0, reads)
        assertEquals(listOf(emptyList(), listOf(1L, 2L)), bindings)
        assertEquals(1, releases)
    }
}
