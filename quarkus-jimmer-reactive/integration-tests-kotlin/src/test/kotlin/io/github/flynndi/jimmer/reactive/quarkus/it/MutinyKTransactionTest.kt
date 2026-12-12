package io.github.flynndi.jimmer.reactive.quarkus.it

import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.kt.model.by
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.quarkus.test.junit.QuarkusTest
import io.quarkus.vertx.core.runtime.context.VertxContextSafetyToggle
import io.smallrye.common.vertx.VertxContext
import io.smallrye.mutiny.Uni
import io.vertx.core.Vertx
import io.vertx.sqlclient.Pool
import jakarta.inject.Inject
import jakarta.inject.Singleton
import jakarta.transaction.Transactional
import org.babyfish.jimmer.kt.new
import org.babyfish.jimmer.sql.ast.mutation.SaveMode
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit

@Singleton
open class MixedBookWriter {
    @Transactional
    open fun writeBoth(kSql: MutinyKSqlClient, jSql: MutinyJSqlClient, rollback: RuntimeException): Uni<Void> {
        val first = new(Book::class).by { name = "Kotlin" }
        val second = new(Book::class).by { name = "Java" }
        return kSql.save(first) { setMode(SaveMode.INSERT_ONLY); setTransactionRequired(true) }
            .flatMap { jSql.findById(Book::class.java, it.modifiedEntity.id) }
            .flatMap { fromKotlin ->
                assertEquals("Kotlin", fromKotlin?.name)
                val session = requireNotNull(fromKotlin?.subtitle)
                jSql.saveCommand(second).setMode(SaveMode.INSERT_ONLY).setTransactionRequired(true).execute()
                    .flatMap { kSql.findById(Book::class, it.modifiedEntity.id) }
                    .invoke { fromJava ->
                        assertEquals("Java", fromJava?.name)
                        assertEquals(session, fromJava?.subtitle)
                    }
            }
            .flatMap { Uni.createFrom().failure<Void>(rollback) }
    }
}

@QuarkusTest
class MutinyKTransactionTest {
    @Inject lateinit var writer: MixedBookWriter
    @Inject lateinit var kSql: MutinyKSqlClient
    @Inject lateinit var jSql: MutinyJSqlClient
    @Inject lateinit var vertx: Vertx
    @Inject lateinit var pool: Pool

    @Test
    fun bothMutinyClientsShareTheDeclarativeTransactionAndRollBackTogether() {
        val timeout = Duration.ofSeconds(10)
        // Capture the actual backend PID and transaction ID at each INSERT, independently of subsequent reads.
        pool.query("""
            create temporary table book(
                id bigint generated always as identity primary key, name text not null unique,
                subtitle text default (pg_backend_pid()::text || '/' || txid_current()::text), store_id bigint
            )
        """).execute().await(timeout)
        try {
            val context = VertxContext.getOrCreateDuplicatedContext(vertx)
            VertxContextSafetyToggle.setContextSafe(context, true)
            val rollback = IllegalStateException("rollback both writes")
            val result = CompletableFuture<Void>()
            context.runOnContext {
                Uni.createFrom().deferred { writer.writeBoth(kSql, jSql, rollback) }.subscribe()
                    .with(result::complete, result::completeExceptionally)
            }
            val failure = assertThrows(ExecutionException::class.java) { result.get(10, TimeUnit.SECONDS) }
            assertSame(rollback, failure.cause)
            assertTrue(pool.query("select id from pg_temp.book").execute().await(timeout).none())
        } finally {
            pool.query("drop table pg_temp.book").execute().await(timeout)
        }
    }
}
