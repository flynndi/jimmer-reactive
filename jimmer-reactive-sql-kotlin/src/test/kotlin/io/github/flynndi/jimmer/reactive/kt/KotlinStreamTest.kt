package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveConnection
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.ReactiveResultSet
import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.kt.model.id
import io.github.flynndi.jimmer.reactive.kt.runtime.createKQuery
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletableFuture.completedFuture
import java.util.concurrent.Flow.Subscriber
import java.util.concurrent.Flow.Subscription
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.jdk9.asFlow
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class KotlinStreamTest : ReactiveConnection by QueryTestConnection() {
    private val requests = mutableListOf<Long>()
    private var cancels = 0
    private var releases = 0
    private var cleanup = completedFuture<Void>(null)
    private val javaClient =
        ReactiveJSqlClient.newBuilder()
            .setDefaultBatchSize(2)
            .setConnectionManager(
                ReactiveConnectionManager.of(
                    { completedFuture(this) },
                    {
                        releases++
                        completedFuture(null)
                    },
                )
            )
            .build()
    private val client = ReactiveKSqlClient(javaClient)

    override fun isTransactionActive() = true

    override fun stream(
        sql: String,
        args: List<Any?>,
        batchSize: Int,
        subscriber: Subscriber<in ReactiveResultSet.Row>,
    ): CompletableFuture<Void> {
        val closed = CompletableFuture<Void>()
        subscriber.onSubscribe(
            object : Subscription {
                var id = 0L

                override fun request(n: Long) {
                    requests += n
                    check(n in 1..1024)
                    repeat(n.toInt()) {
                        val value = ++id
                        subscriber.onNext(ReactiveResultSet.Row { value })
                    }
                }

                override fun cancel() {
                    cancels++
                    cleanup.thenRun { closed.complete(null) }
                }
            }
        )
        return closed
    }

    @Test
    fun bridgePrefetchIsBoundedEvenForLargeDriverBatches() = runBlocking {
        val raw = javaClient.createKQuery(Book::class) { select(table.id) }
        assertEquals(1L, raw.stream(Int.MAX_VALUE).asFlow().first())
        assertEquals(listOf(System.getProperty("kotlinx.coroutines.channels.defaultBuffer", "64").toLong()), requests)
        requests.clear()
        assertEquals(1L, client.createQuery(Book::class) { select(table.id) }.stream(Int.MAX_VALUE).first())
        assertEquals(listOf(ReactiveJSqlClient.Builder.DEFAULT_BATCH_SIZE.toLong()), requests)
    }

    @Test
    fun slowCollectionRequestsOneBatchAtATimeAndTakeCancels() = runBlocking {
        val query = client.createQuery(Book::class) { select(table.id) }.distinct()
        val rows: Flow<Long> = (query unionAll query).stream()
        assertTrue(requests.isEmpty())
        val values =
            rows
                .onEach {
                    if (it == 1L) {
                        yield()
                        assertEquals(listOf(2L), requests)
                        assertEquals(0, releases)
                    }
                }
                .take(3)
                .toList()
        assertEquals(listOf(1L, 2L, 3L), values)
        assertEquals(listOf(2L, 2L), requests)
        assertEquals(1, cancels)
        assertEquals(1, releases)
        assertEquals(1L, rows.first())
        assertEquals(2, releases)
    }

    @Test
    fun collectorFailureCancelsAndPreservesTheCause() = runBlocking {
        val query = client.createQuery(Book::class) { select(table.id) }
        val failure = IllegalStateException("stop")
        assertSame(failure, runCatching { query.stream(3).collect { throw failure } }.exceptionOrNull())
        assertThrows(IllegalArgumentException::class.java) { query.stream(0) }
        assertEquals(listOf(3L), requests)
        assertEquals(1, cancels)
        assertEquals(1, releases)
    }

    private suspend fun ReactiveKSqlClient.pauseAtFirstRow(paused: CompletableDeferred<Unit>) {
        createQuery(Book::class) { select(table.id) }
            .stream(1)
            .collect {
                paused.complete(Unit)
                awaitCancellation()
            }
    }

    @Test
    fun cancellingTheWholeScopeStillWaitsForTheDriversCleanup() = runBlocking {
        withTimeout(5000) {
            cleanup = CompletableFuture()
            val paused = CompletableDeferred<Unit>()
            val stopped = CompletableDeferred<Unit>()
            val outer = launch {
                client.withConnection(this@KotlinStreamTest) { bound ->
                    try {
                        bound.pauseAtFirstRow(paused)
                    } finally {
                        stopped.complete(Unit)
                    }
                }
            }
            try {
                paused.await()
                outer.cancel()
                stopped.await()
                yield()
                assertEquals(1, cancels)
                assertFalse(outer.isCompleted)
            } finally {
                cleanup.complete(null)
            }
            outer.join()
            assertTrue(outer.isCancelled)
        }
    }

    @Test
    fun withConnectionWaitsForCleanupAfterItsChildWasCancelled() = runBlocking {
        withTimeout(5000) {
            cleanup = CompletableFuture()
            val paused = CompletableDeferred<Unit>()
            val childStopped = CompletableDeferred<Unit>()
            val outer = async {
                client.withConnection(this@KotlinStreamTest) { bound ->
                    val child = launch { bound.pauseAtFirstRow(paused) }
                    paused.await()
                    child.cancelAndJoin()
                    childStopped.complete(Unit)
                }
            }
            childStopped.await()
            try {
                yield()
                assertEquals(1, cancels)
                assertFalse(outer.isCompleted)
            } finally {
                cleanup.complete(null)
            }
            outer.await()
            assertEquals(0, releases)
        }
    }
}
