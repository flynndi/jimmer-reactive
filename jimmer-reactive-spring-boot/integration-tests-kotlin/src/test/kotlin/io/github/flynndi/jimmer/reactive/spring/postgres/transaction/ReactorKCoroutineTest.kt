package io.github.flynndi.jimmer.reactive.spring.postgres.transaction

import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.kt.model.by
import io.github.flynndi.jimmer.reactive.spring.ReactorKSqlClient
import io.github.flynndi.jimmer.reactive.spring.postgres.support.PostgresKotlinTestSupport
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.reactor.awaitSingleOrNull
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import org.babyfish.jimmer.kt.new
import org.babyfish.jimmer.sql.ast.mutation.SaveMode
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.springframework.context.annotation.AnnotationConfigApplicationContext
import org.springframework.r2dbc.connection.R2dbcTransactionManager
import org.springframework.transaction.annotation.EnableTransactionManagement
import org.springframework.transaction.annotation.Transactional
import org.springframework.transaction.reactive.TransactionSynchronization
import org.springframework.transaction.reactive.TransactionSynchronizationManager
import org.springframework.transaction.reactive.executeAndAwait
import reactor.core.publisher.Mono

internal class ReactorKCoroutineTest : PostgresKotlinTestSupport() {

    @EnableTransactionManagement class Config

    open class Writer(private val sql: ReactorKSqlClient) {
        @Transactional
        open suspend fun write(name: String, fail: Boolean): Long {
            val id = sql.insert(name)
            yield()
            check(sql.findById(Book::class, id).awaitSingleOrNull()?.name == name)
            if (fail) error("rollback after suspension")
            return id
        }

        @Transactional
        open suspend fun writeAndWait(signals: Signals) {
            signals.writeAndWait(sql)
        }
    }

    class Signals {
        val inserted = CompletableDeferred<Long>()
        val completed = CompletableDeferred<Int>()

        suspend fun writeAndWait(sql: ReactorKSqlClient) {
            val manager = TransactionSynchronizationManager.forCurrentTransaction().awaitSingle()
            manager.registerSynchronization(
                object : TransactionSynchronization {
                    override fun afterCompletion(status: Int) = Mono.fromRunnable<Void> { completed.complete(status) }
                }
            )
            inserted.complete(sql.insert("cancelled"))
            awaitCancellation()
        }
    }

    @Test
    fun suspendMethodCommitsAndRollsBackThroughSpringProxy() = withWriter { writer ->
        val failure = runCatching { writer.write("discarded", true) }.exceptionOrNull()
        assertEquals("rollback after suspension", failure?.message)
        writer.write("committed", false)
        val names = db.sql("select name from book").mapValue(String::class.java).all()
        assertEquals(listOf("committed"), names.collectList().awaitSingle())
    }

    @Test
    fun cancellingSuspendMethodRollsBackAnObservedInsert() = withWriter { writer ->
        assertCancellation { writer.writeAndWait(it) }
    }

    @Test
    fun cancellingExecuteAndAwaitRollsBackAnObservedInsert() = runBlocking {
        assertCancellation { signals -> tx.executeAndAwait { signals.writeAndWait(sql) } }
    }

    private suspend fun assertCancellation(write: suspend (Signals) -> Unit) =
        withTimeout(15_000) {
            val signals = Signals()
            val writing = launch { write(signals) }
            val id = signals.inserted.await()
            writing.cancelAndJoin()
            // A different connection cannot see an uncommitted row, even before rollback.
            assertEquals(TransactionSynchronization.STATUS_ROLLED_BACK, signals.completed.await())
            assertNull(sql.findById(Book::class, id).awaitSingleOrNull())
        }

    private fun withWriter(test: suspend (Writer) -> Unit) = runBlocking {
        AnnotationConfigApplicationContext().use { context ->
            context.beanFactory.registerSingleton("sql", sql)
            context.beanFactory.registerSingleton("transactionManager", R2dbcTransactionManager(factory))
            context.register(Config::class.java, Writer::class.java)
            context.refresh()
            withTimeout(15_000) { test(context.getBean(Writer::class.java)) }
        }
    }
}

private suspend fun ReactorKSqlClient.insert(title: String): Long =
    save(new(Book::class).by { name = title }, SaveMode.INSERT_ONLY) {
            setTransactionRequired(true)
        }
        .awaitSingle()
        .modifiedEntity
        .id
