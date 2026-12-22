package io.github.flynndi.jimmer.reactive.kt.postgres

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.kt.*
import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.kt.model.id
import io.github.flynndi.jimmer.reactive.kt.model.name
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.future.await
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class KotlinExternalTransactionTest : KotlinPostgresTestSupport() {
    private val client by lazy {
        ReactiveKSqlClient(
            ReactiveJSqlClient.newBuilder()
                .setDialect(VertxPostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .build()
        )
    }

    @Test
    fun callerRetainsItsTransactionAcrossSuspensionAndAfterTheBlock() = runBlocking {
        withTimeout(10_000) {
            val raw = pool.connection.toCompletionStage().await()
            try {
                suspend fun execute(sql: String) = raw.query(sql).execute().toCompletionStage().await()
                execute("create temporary table book(name text)")
                val tx = raw.begin().toCompletionStage().await()
                execute("insert into book values ('uncommitted')")
                val firstRead = CompletableDeferred<ReactiveKSqlClient>()
                val resume = CompletableDeferred<Unit>()
                val read = async {
                    client.withConnection(VertxReactiveConnection(raw)) { bound ->
                        assertEquals(listOf("uncommitted"), bound.names())
                        launch {
                            firstRead.complete(bound)
                            resume.await()
                            assertEquals(listOf("uncommitted"), bound.names())
                        }
                        Unit
                    }
                }
                val expired = firstRead.await()
                assertFalse(read.isCompleted)
                resume.complete(Unit)
                read.await()
                assertInstanceOf(IllegalStateException::class.java, runCatching { expired.names() }.exceptionOrNull())

                val failure =
                    runCatching {
                            client.withConnection(VertxReactiveConnection(raw)) { error("leave rollback to the caller") }
                        }
                        .exceptionOrNull()
                assertEquals("leave rollback to the caller", failure?.message)
                execute("insert into book values ('after callback')")
                assertEquals(2L, execute("select count(*) from book").first().getLong(0))
                tx.rollback().toCompletionStage().await()
                assertEquals(0L, execute("select count(*) from book").first().getLong(0))
            } finally {
                raw.close().toCompletionStage().await()
            }
        }
    }

    @Test
    fun streamingChildrenReleaseCursorsBeforeReturningTheCallersConnection() = runBlocking {
        withTimeout(10_000) {
            val raw = pool.connection.toCompletionStage().await()
            try {
                suspend fun execute(sql: String) = raw.query(sql).execute().toCompletionStage().await()
                execute("create temporary table book(id bigint primary key)")
                // Capture the owning Vert.x context when begin completes, before resuming this coroutine.
                val (tx, connection) = raw.begin().map { it to VertxReactiveConnection(raw) }.toCompletionStage().await()
                execute("insert into book select generate_series(1, 10)")

                suspend fun assertResources(expected: Long) {
                    assertSame(tx, raw.transaction())
                    val sql =
                        """
                        select (select count(*) from pg_cursors where name <> ''),
                               (select count(*) from pg_prepared_statements where name <> '')
                    """
                    val state = execute(sql).first()
                    assertEquals(expected, state.getLong(0), "cursors")
                    assertEquals(expected, state.getLong(1), "prepared statements")
                }

                fun ReactiveKSqlClient.ids() =
                    createQuery(Book::class) {
                            orderBy(table.id)
                            select(table.id)
                        }
                        .stream(2)

                val escaped =
                    client.withConnection(connection) { bound ->
                        val rows = bound.ids()
                        assertEquals(listOf(1L, 2L, 3L), rows.take(3).toList())
                        rows
                    }
                assertResources(0)
                val error = runCatching { escaped.first() }.exceptionOrNull()
                assertInstanceOf(IllegalStateException::class.java, error)
                assertTrue(error?.message.orEmpty().contains("connection callback has completed"))

                val paused = CompletableDeferred<Job>()
                val outer = async {
                    client.withConnection(connection) { bound ->
                        launch {
                            bound.ids().collect {
                                paused.complete(coroutineContext.job)
                                awaitCancellation()
                            }
                        }
                    }
                }
                val child = paused.await()
                try {
                    assertFalse(outer.isCompleted)
                    assertResources(1)
                } finally {
                    child.cancelAndJoin()
                }
                outer.await()
                assertResources(0)
                assertEquals(10L, execute("select count(*) from book").first().getLong(0))
                tx.rollback().toCompletionStage().await()
                assertEquals(0L, execute("select count(*) from book").first().getLong(0))
            } finally {
                raw.close().toCompletionStage().await()
            }
        }
    }

    private suspend fun ReactiveKSqlClient.names() = executeQuery(Book::class) { select(table.name) }
}
