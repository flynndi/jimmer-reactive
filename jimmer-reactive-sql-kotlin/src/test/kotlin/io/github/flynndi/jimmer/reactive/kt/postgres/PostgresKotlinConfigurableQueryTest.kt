package io.github.flynndi.jimmer.reactive.kt.postgres

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.kt.*
import io.github.flynndi.jimmer.reactive.kt.model.*
import io.github.flynndi.jimmer.reactive.kt.model.dto.BookSummary
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection
import kotlinx.coroutines.future.await
import kotlinx.coroutines.runBlocking
import org.babyfish.jimmer.kt.isLoaded
import org.babyfish.jimmer.sql.ast.Selection
import org.babyfish.jimmer.sql.ast.tuple.Tuple2
import org.babyfish.jimmer.sql.exception.EmptyResultException
import org.babyfish.jimmer.sql.exception.TooManyResultsException
import org.babyfish.jimmer.sql.kt.ast.expression.*
import org.babyfish.jimmer.sql.runtime.TupleMapper
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

class PostgresKotlinConfigurableQueryTest : KotlinPostgresTestSupport() {
    private lateinit var sql: ReactiveKSqlClient

    @BeforeEach
    fun seed() = runBlocking {
        execute("create temporary table book_store(id bigint primary key)")
        execute("insert into pg_temp.book_store values (10)")
        execute("create temporary table book(id bigint primary key, name text, subtitle text, store_id bigint)")
        execute(
            """
            insert into pg_temp.book values
            (3, 'Kotlin', 'Volume 2', 10), (1, 'Jimmer', null, 10), (2, 'Kotlin', 'Volume 1', null)
        """
        )
        sql =
            ReactiveKSqlClient(
                ReactiveJSqlClient.newBuilder()
                    .setDialect(VertxPostgresDialect())
                    .setConnectionManager(VertxReactiveConnection.manager(pool))
                    .build()
            )
    }

    @Test
    fun pagesSlicesAndCountsUseTheSameProjectionAndStableOrdering() = runBlocking {
        val query =
            sql.createQuery(Book::class) {
                byName(null)
                select(
                    table.fetchBy {
                        name()
                        subtitle()
                    }
                )
            }
        val page = query.fetchPage(1, 2)
        assertEquals(3L, page.totalRowCount)
        assertEquals(2L, page.totalPageCount)
        assertEquals(3L, page.rows.single().id)
        assertEquals("Volume 2", page.rows.single().subtitle)
        assertFalse(isLoaded(page.rows.single(), Book::store))
        val slice = query.fetchSlice(2, 0)
        assertTrue(slice.isHead)
        assertFalse(slice.isTail)
        assertEquals(listOf(1L, 2L), slice.rows.map { it.id })
        assertEquals(3L, query.limit(1).offset(1).fetchUnlimitedCount())
        assertEquals(listOf(2L), query.limit(1, 1).execute().map { it.id })
        assertEquals(3, query.execute().size)
    }

    @Test
    fun configuredQueriesKeepNullValuesAndDistinguishMissingAndDuplicateRows() = runBlocking {
        val missing =
            sql.createQuery(Book::class) {
                where(table.id eq 99L)
                select(table.name)
            }
        assertFalse(missing.exists())
        assertNull(missing.fetchFirstOrNull())
        assertNull(missing.fetchOneOrNull())
        assertInstanceOf(EmptyResultException::class.java, runCatching { missing.fetchOne() }.exceptionOrNull())
        val names =
            sql.createQuery(Book::class) {
                where(table.name eq "Kotlin")
                select(table.name)
            }
        assertTrue(names.limit(0).offset(10).exists())
        assertEquals("Kotlin", names.fetchFirst())
        assertEquals("Kotlin", names.distinct().fetchOne())
        assertInstanceOf(TooManyResultsException::class.java, runCatching { names.fetchOneOrNull() }.exceptionOrNull())
        val first: String? =
            sql.createQuery(Book::class) {
                    where(table.id eq 1L)
                    select(table.subtitle)
                }
                .fetchOne()
        assertNull(first)
    }

    @Test
    fun groupedAndMultiColumnQueriesPreserveTupleTypesAndMapper() = runBlocking {
        val grouped =
            sql.createQuery(Book::class) {
                groupBy(table.name)
                having(rowCount() gt 1L)
                select(table.name, rowCount())
            }
        assertTrue(grouped.exists())
        assertEquals(listOf(Tuple2("Kotlin", 2L)), grouped.execute())
        val count =
            sql.createQuery(Book::class) {
                where(table.id eq 99L)
                selectCount()
            }
        assertTrue(count.exists())
        assertEquals(0L, count.fetchOne())
        val row: Tuple2<Long, String?> =
            sql.createQuery(Book::class) {
                    where(table.id eq 1L)
                    select(selection1 = table.id, selection2 = table.subtitle)
                }
                .fetchOne()
        assertEquals(Tuple2(1L, null), row)
        val mapped =
            sql.createQuery(Book::class) {
                    where(table.id eq 3L)
                    val columns = listOf<Selection<*>>(table.name, table.subtitle)
                    select(
                        object : TupleMapper<String> {
                            override fun getSelections() = columns

                            override fun createTuple(args: Array<out Any?>) = args.joinToString(": ")
                        }
                    )
                }
                .fetchOne()
        assertEquals("Kotlin: Volume 2", mapped)
    }

    @Test
    fun kspDtoProjectionMapsNestedViewsAndNullableColumns() = runBlocking {
        fun summary(id: Long) =
            sql.createQuery(Book::class) {
                where(table.id eq id)
                select(table.fetch(BookSummary::class))
            }
        val dto: BookSummary = summary(1L).fetchOne()
        assertEquals("Jimmer", dto.name)
        assertNull(dto.subtitle)
        assertEquals(10L, dto.store?.id)
        assertNull(summary(2L).fetchOne().store)
        assertNull(summary(99L).fetchOneOrNull())
    }

    @Test
    fun mergedQueriesAndLocksUseTheExternalTransaction() = runBlocking {
        val raw = pool.connection.toCompletionStage().await()
        try {
            val tx = raw.begin().toCompletionStage().await()
            raw.query("insert into pg_temp.book values (4, 'pending', null, null)").execute().toCompletionStage().await()
            sql.withConnection(VertxReactiveConnection(raw)) { bound ->
                fun name(id: Long) =
                    bound.createQuery(Book::class) {
                        where(table.id eq id)
                        select(table.name)
                    }
                assertEquals("pending", name(4L).forUpdate().fetchOne())
                assertEquals(listOf("Jimmer", "pending"), (name(1L) union name(4L)).execute().sorted())
                assertEquals(listOf("Kotlin", "Kotlin"), (name(2L) unionAll name(3L)).execute())
            }
            tx.rollback().toCompletionStage().await()
        } finally {
            raw.close().toCompletionStage().await()
        }
        assertFalse(
            sql.createQuery(Book::class) {
                    where(table.id eq 4L)
                    select(table.name)
                }
                .exists()
        )
    }
}
