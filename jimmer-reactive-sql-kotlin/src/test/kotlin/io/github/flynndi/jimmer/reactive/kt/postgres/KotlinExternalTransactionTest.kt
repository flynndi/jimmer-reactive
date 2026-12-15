package io.github.flynndi.jimmer.reactive.kt.postgres

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.kt.*
import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.kt.model.name
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.future.await
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class KotlinExternalTransactionTest : KotlinPostgresTestSupport() {
    @Test
    fun callerRetainsItsTransactionAcrossSuspensionAndAfterTheBlock() = runBlocking {
        withTimeout(10_000) {
            val client =
                ReactiveKSqlClient(
                    ReactiveJSqlClient.newBuilder()
                        .setDialect(VertxPostgresDialect())
                        .setConnectionManager(VertxReactiveConnection.manager(pool))
                        .build()
                )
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

    private suspend fun ReactiveKSqlClient.names() = executeQuery(Book::class) { select(table.name) }
}
