package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.transaction

import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.kt.model.by
import io.github.flynndi.jimmer.reactive.kt.model.fetchBy
import io.github.flynndi.jimmer.reactive.kt.model.name
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.it.support.MixedBookWriter
import io.github.flynndi.jimmer.reactive.quarkus.uni
import io.quarkus.reactive.datasource.ReactiveDataSource
import io.quarkus.test.junit.QuarkusTest
import io.quarkus.vertx.core.runtime.context.VertxContextSafetyToggle
import io.smallrye.common.vertx.VertxContext
import io.smallrye.mutiny.Multi
import io.smallrye.mutiny.Uni
import io.vertx.core.Context
import io.vertx.core.Vertx
import io.vertx.sqlclient.Pool
import jakarta.inject.Inject
import java.time.Duration
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.future.await
import kotlinx.coroutines.yield
import org.babyfish.jimmer.kt.new
import org.babyfish.jimmer.sql.ast.mutation.SaveMode
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

@QuarkusTest
class MutinyKTransactionTest {
    @Inject lateinit var writer: MixedBookWriter
    @Inject lateinit var kSql: MutinyKSqlClient
    @Inject lateinit var jSql: MutinyJSqlClient
    @Inject lateinit var sql: ReactiveKSqlClient
    @Inject @ReactiveDataSource("inventory") lateinit var inventory: ReactiveKSqlClient
    @Inject lateinit var vertx: Vertx
    @Inject lateinit var pool: Pool

    private val timeout = Duration.ofSeconds(10)
    private lateinit var context: Context

    @BeforeEach
    fun createTable() {
        context = safeContext()
        // Capture the actual backend PID and transaction ID at each INSERT, independently of subsequent reads.
        pool
            .query(
                """
            create temporary table book(
                id bigint generated always as identity primary key, name text not null unique,
                subtitle text default (pg_backend_pid()::text || '/' || txid_current()::text), store_id bigint
            )
        """
            )
            .execute()
            .await(timeout)
    }

    @AfterEach
    fun dropTable() {
        pool.query("drop table pg_temp.book").execute().await(timeout)
    }

    private fun safeContext() =
        VertxContext.getOrCreateDuplicatedContext(vertx).also {
            VertxContextSafetyToggle.setContextSafe(it, true)
        }

    private fun <T> onContext(target: Context = context, action: () -> T): T {
        val result = CompletableFuture<T>()
        target.runOnContext {
            runCatching(action).fold(result::complete, result::completeExceptionally)
        }
        return result.get(10, TimeUnit.SECONDS)
    }

    private fun <T> write(work: suspend ReactiveKSqlClient.() -> T) = onContext {
        writer.write(sql, work).subscribeAsCompletionStage()
    }

    private suspend fun ReactiveKSqlClient.insert(title: String): Book {
        val book = new(Book::class).by { name = title }
        val saved = save(book, SaveMode.INSERT_ONLY) { setTransactionRequired(true) }
        return findOneById(Book::class, saved.modifiedEntity.id)
    }

    private fun names() = pool.query("select name from pg_temp.book").execute().await(timeout).map { it.getString(0) }

    @Test
    fun streamRebuildsBothSidesOfTheUnionInsideEachUniTransaction() {
        pool.query("insert into pg_temp.book(name) values ('Jimmer'), ('Kotlin')").execute().await(timeout)
        var title = "Jimmer"
        val builds = mutableListOf<String>()
        val query =
            kSql.createQuery(Book::class) {
                assertSame(context, Vertx.currentContext())
                builds += title
                where(table.name eq title)
                select(table.fetchBy { name() })
            }
        val rows: Multi<Book> = (query unionAll query).stream(1)
        assertTrue(builds.isEmpty())

        val first = onContext {
            writer.consume { rows.select().first(1).collect().asList() }.subscribeAsCompletionStage()
        }
        assertEquals(listOf("Jimmer"), first.get(10, TimeUnit.SECONDS).map { it.name })
        title = "Kotlin"
        val all = onContext { writer.consume { rows.collect().asList() }.subscribeAsCompletionStage() }
        assertEquals(listOf("Kotlin", "Kotlin"), all.get(10, TimeUnit.SECONDS).map { it.name })
        assertEquals(listOf("Jimmer", "Jimmer", "Kotlin", "Kotlin"), builds)
    }

    @Test
    fun cancellingTheConsumingUniRollsBackTheStreamedWrite() {
        val book = new(Book::class).by { name = "pending" }
        val rows = kSql.createQuery(Book::class) { select(table.name) }.stream()
        val paused = CompletableFuture<String>()
        val pending = onContext {
            writer
                .consume {
                    kSql.save(book, SaveMode.INSERT_ONLY).chain { _ ->
                        rows
                            .onItem()
                            .call { name ->
                                paused.complete(name)
                                Uni.createFrom().nothing<Void>()
                            }
                            .collect()
                            .asList()
                    }
                }
                .subscribeAsCompletionStage()
        }
        try {
            CompletableFuture.anyOf(paused, pending).get(10, TimeUnit.SECONDS)
            assertEquals("pending", paused.resultNow())
            assertFalse(pending.isDone)
        } finally {
            onContext { pending.cancel(false) }
        }
        assertTrue(pending.isCancelled)
        assertTrue(names().isEmpty())
    }

    @Test
    fun bothMutinyClientsShareTheDeclarativeTransactionAndRollBackTogether() {
        val rollback = IllegalStateException("rollback both writes")
        val result = onContext { writer.writeBoth(kSql, jSql, rollback).subscribeAsCompletionStage() }
        val failure = assertThrows(ExecutionException::class.java) { result.get(10, TimeUnit.SECONDS) }
        assertSame(rollback, failure.cause)
        assertTrue(names().isEmpty())
    }

    @Test
    fun startsEachCoroutineOnTheSubscribersSafeContext() {
        var calls = 0
        val read = sql.uni {
            calls++
            yield()
            assertNull(findById(Book::class, 1L))
            Vertx.currentContext()
        }
        assertThrows(IllegalStateException::class.java) { read.await().atMost(timeout) }
        val unsafe = VertxContext.getOrCreateDuplicatedContext(vertx)
        VertxContextSafetyToggle.setContextSafe(unsafe, false)
        val failure =
            onContext(unsafe) {
                assertTrue(VertxContextSafetyToggle.isExplicitlyMarkedAsUnsafe(Vertx.currentContext()))
                read.subscribeAsCompletionStage()
            }
        assertInstanceOf(
            IllegalStateException::class.java,
            assertThrows(ExecutionException::class.java) { failure.get(10, TimeUnit.SECONDS) }.cause,
        )
        assertEquals(0, calls)
        for (target in listOf(context, safeContext())) {
            val result = onContext(target) { read.subscribeAsCompletionStage() }
            assertSame(target, result.get(10, TimeUnit.SECONDS))
        }
        assertEquals(2, calls)
    }

    @Test
    fun suspendingWorkAndMutinyShareTheTransactionAndRollBackTogether() {
        val rollback = IllegalStateException("rollback after suspension")
        val pending =
            write<Unit> {
                val first = insert("coroutine")
                yield()
                assertSame(context, Vertx.currentContext())
                val input = new(Book::class).by { name = "mutiny" }
                val second =
                    kSql
                        .save(input, SaveMode.INSERT_ONLY) { setTransactionRequired(true) }
                        .subscribeAsCompletionStage()
                        .await()
                        .modifiedEntity
                assertEquals(requireNotNull(first.subtitle), findOneById(Book::class, second.id).subtitle)
                throw rollback
            }
        val failure = assertThrows(ExecutionException::class.java) { pending.get(10, TimeUnit.SECONDS) }
        assertSame(rollback, failure.cause)
        assertTrue(names().isEmpty())
    }

    @Test
    fun rejectsSwitchingPoolsAfterSuspension() {
        val pending = write {
            insert("rollback")
            yield()
            inventory.findById(Book::class, 1L)
        }
        val failure = assertThrows(ExecutionException::class.java) { pending.get(10, TimeUnit.SECONDS) }
        assertTrue(failure.cause?.message?.contains("Cannot use Jimmer data source 'inventory'") == true, failure::toString)
        assertTrue(names().isEmpty())
    }

    @Test
    fun cancellingTheCoroutineFailsTheUniAndRollsBack() {
        val pending =
            write<Unit> {
                insert("aborted")
                currentCoroutineContext().cancel()
                yield()
            }
        assertThrows(CancellationException::class.java) { pending.get(10, TimeUnit.SECONDS) }
        assertTrue(names().isEmpty())
    }

    @Test
    fun cancellationRollsBackAndReleasesTheOnlyConnectionForTheNextCommit() {
        val inserted = CompletableFuture<Unit>()
        val stopped = CompletableFuture<Unit>()
        val pending =
            write<Unit> {
                insert("cancelled")
                try {
                    inserted.complete(Unit)
                    awaitCancellation()
                } finally {
                    stopped.complete(Unit)
                }
            }
        try {
            CompletableFuture.anyOf(inserted, pending).get(10, TimeUnit.SECONDS)
            assertFalse(pending.isDone)
        } finally {
            onContext { pending.cancel(false) }
        }
        assertTrue(pending.isCancelled)
        stopped.get(10, TimeUnit.SECONDS)
        assertTrue(names().isEmpty())
        val committed = write { insert("committed") }.get(10, TimeUnit.SECONDS)
        assertEquals(listOf(committed.name), names())
    }
}
