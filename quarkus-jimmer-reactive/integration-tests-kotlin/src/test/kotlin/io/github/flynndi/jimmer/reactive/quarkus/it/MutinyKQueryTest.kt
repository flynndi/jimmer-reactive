package io.github.flynndi.jimmer.reactive.quarkus.it

import io.github.flynndi.jimmer.reactive.*
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
import io.github.flynndi.jimmer.reactive.kt.model.*
import io.github.flynndi.jimmer.reactive.kt.model.dto.BookSummary
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection
import io.quarkus.test.junit.QuarkusTest
import io.quarkus.vertx.core.runtime.context.VertxContextSafetyToggle
import io.smallrye.common.vertx.VertxContext
import io.smallrye.mutiny.Uni
import io.vertx.core.Vertx
import io.vertx.sqlclient.Pool
import jakarta.inject.Inject
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletableFuture.completedFuture
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.runBlocking
import org.babyfish.jimmer.Page
import org.babyfish.jimmer.sql.ast.tuple.Tuple2
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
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

@QuarkusTest
class PostgresMutinyKQueryTest {
    @Inject lateinit var pool: Pool
    @Inject lateinit var sql: MutinyKSqlClient
    @Inject lateinit var vertx: Vertx

    private val timeout = Duration.ofSeconds(10)

    private fun <T> Uni<T>.result() = await().atMost(timeout)

    @BeforeEach
    fun seed() {
        pool
            .query(
                """
            create temporary table book_store(id bigint primary key);
            insert into pg_temp.book_store values (10);
            create temporary table book(id bigint primary key, name text, subtitle text, store_id bigint);
            insert into pg_temp.book values (1, 'Jimmer', null, 10), (2, 'Kotlin', 'DSL', null)
        """
            )
            .execute()
            .await(timeout)
    }

    @AfterEach
    fun dropTables() {
        pool.query("drop table if exists pg_temp.book, pg_temp.book_store").execute().await(timeout)
    }

    @Test
    fun pageResolvesItsTenantForEachSubscription() {
        val tenants =
            listOf("Jimmer", "Kotlin").associateBy {
                VertxContext.getOrCreateDuplicatedContext(vertx).also { ctx ->
                    VertxContextSafetyToggle.setContextSafe(ctx, true)
                }
            }
        assertEquals(2, tenants.size)
        val bindings = mutableListOf<String>()
        val page: Uni<Page<Book>> =
            sql.createQuery(Book::class) {
                    val keyword = tenants.getValue(Vertx.currentContext())
                    bindings += keyword
                    byName(keyword)
                    select(
                        table.fetchBy {
                            name()
                            subtitle()
                        }
                    )
                }
                .fetchPage(0, 20)
        assertTrue(bindings.isEmpty())
        for ((context, tenant) in tenants) {
            val result = CompletableFuture<Page<Book>>()
            context.runOnContext { page.subscribe().with(result::complete, result::completeExceptionally) }
            val books = result.get(10, TimeUnit.SECONDS)
            assertEquals(1L, books.totalRowCount)
            assertEquals(tenant, books.rows.single().name)
        }
        assertEquals(tenants.values.toList(), bindings)
    }

    @Test
    fun tupleViewAndMergedQueriesKeepTheirTypesAndCardinality() {
        val projected: Uni<Tuple2<Long, String?>> =
            sql.createQuery(Book::class) {
                    where(table.id eq 1L)
                    select(table.id, table.subtitle)
                }
                .fetchOne()
        assertEquals(Tuple2(1L, null), projected.result())
        val dto: Uni<BookSummary?> =
            sql.createQuery(Book::class) {
                    where(table.id eq 1L)
                    select(table.fetch(BookSummary::class))
                }
                .fetchOneOrNull()
        assertEquals(10L, dto.result()?.store?.id)
        fun name(id: Long) =
            sql.createQuery(Book::class) {
                where(table.id eq id)
                select(table.name)
            }
        assertEquals(listOf("Jimmer", "Kotlin"), (name(1L) union name(2L)).execute().result().sorted())
        assertEquals(listOf("Kotlin", "Kotlin"), (name(2L) unionAll name(2L)).execute().result())
        assertEquals("Kotlin", name(2L).fetchFirst().result())
        assertNull(name(3L).fetchFirstOrNull().result())
        assertFalse(name(3L).exists().result())
        val names =
            sql.createQuery(Book::class) {
                byName(null)
                select(table.name)
            }
        assertEquals(2L, names.fetchUnlimitedCount().result())
        assertEquals("Kotlin", names.fetchSlice(1, 1).result().rows.single())
    }

    @Test
    fun subscribesToTheLockingQueryInsideTheExternalTransaction() {
        val raw = pool.connection.await(timeout)
        try {
            val read =
                sql.withConnection(VertxReactiveConnection(raw)) { bound ->
                    bound
                        .createQuery(Book::class) {
                            where(table.id eq 3L)
                            select(table.name)
                        }
                        .forUpdate()
                        .fetchOne()
                }
            val tx = raw.begin().await(timeout)
            raw.query("insert into pg_temp.book values (3, 'uncommitted', null, null)").execute().await(timeout)
            assertEquals("uncommitted", read.result())
            tx.rollback().await(timeout)
            assertNull(raw.transaction())
        } finally {
            raw.close().await(timeout)
        }
    }
}
