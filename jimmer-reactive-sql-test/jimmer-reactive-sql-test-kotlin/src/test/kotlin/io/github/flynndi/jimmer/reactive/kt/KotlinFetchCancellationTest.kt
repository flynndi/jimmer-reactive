package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveConnection
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.ReactiveResultSet
import io.github.flynndi.jimmer.reactive.kt.model.BookStore
import io.github.flynndi.jimmer.reactive.kt.model.fetchBy
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletableFuture.completedFuture
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class KotlinFetchCancellationTest {

    @Test
    fun cancellationDrainsTheFirstAssociationBatchAndSkipsTheNext() = runBlocking {
        val bindings = mutableListOf<List<Any?>>()
        val stores = listOf(1L, 2L, 3L).map { id -> ReactiveResultSet.Row { id } }
        val firstBatch = CompletableFuture<ReactiveResultSet>()
        val connection =
            object : ReactiveConnection {
                override fun select(sql: String, args: List<Any?>): CompletableFuture<ReactiveResultSet> {
                    bindings.add(args.toList())
                    return when (bindings.size) {
                        1 -> completedFuture(ReactiveResultSet(stores))
                        2 -> firstBatch
                        else -> error("Unexpected query after cancellation: $sql")
                    }
                }

                override fun isTransactionActive() = false
            }
        var releases = 0
        val manager =
            ReactiveConnectionManager.of(
                { completedFuture(connection) },
                {
                    releases++
                    completedFuture(null)
                },
            )
        val client = ReactiveKSqlClient(ReactiveJSqlClient.newBuilder().setConnectionManager(manager).build())

        val query =
            launch(start = CoroutineStart.UNDISPATCHED) {
                client.executeQuery(BookStore::class) {
                    select(
                        table.fetchBy {
                            books({ batch(2) }) { name() }
                        }
                    )
                }
            }
        assertEquals(listOf(emptyList(), listOf(1L, 2L)), bindings)
        query.cancelAndJoin()
        assertTrue(query.isCancelled)
        assertFalse(firstBatch.isDone)
        assertEquals(0, releases)

        var reads = 0
        val book = ReactiveResultSet.Row {
            reads++
            1L
        }
        assertTrue(firstBatch.complete(ReactiveResultSet(listOf(book))))
        assertEquals(0, reads)
        assertEquals(listOf(emptyList(), listOf(1L, 2L)), bindings)
        assertEquals(1, releases)
    }
}
