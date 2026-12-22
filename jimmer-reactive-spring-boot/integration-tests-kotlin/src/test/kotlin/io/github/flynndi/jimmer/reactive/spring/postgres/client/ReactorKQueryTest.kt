package io.github.flynndi.jimmer.reactive.spring.postgres.client

import io.github.flynndi.jimmer.reactive.kt.model.*
import io.github.flynndi.jimmer.reactive.kt.model.dto.BookSpecification
import io.github.flynndi.jimmer.reactive.kt.model.dto.BookSummary
import io.github.flynndi.jimmer.reactive.spring.postgres.support.PostgresKotlinTestSupport
import java.util.concurrent.atomic.AtomicInteger
import org.babyfish.jimmer.Page
import org.babyfish.jimmer.Slice
import org.babyfish.jimmer.kt.isLoaded
import org.babyfish.jimmer.meta.ImmutableType
import org.babyfish.jimmer.sql.ast.query.specification.PredicateApplier
import org.babyfish.jimmer.sql.ast.tuple.Tuple2
import org.babyfish.jimmer.sql.exception.EmptyResultException
import org.babyfish.jimmer.sql.exception.TooManyResultsException
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.kt.ast.expression.exists
import org.babyfish.jimmer.sql.kt.ast.query.specification.KSpecificationArgs
import org.babyfish.jimmer.sql.kt.fetcher.newFetcher
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono

internal class ReactorKQueryTest : PostgresKotlinTestSupport() {

    @BeforeEach
    fun seedBooks() {
        await(db.sql("insert into book_store(id) values (10), (20)").then())
        await(
            db.sql(
                    """
            insert into book(id, name, subtitle, store_id) values
                (1, 'Jimmer', null, 10), (2, 'Kotlin', 'DSL', 20)
        """
                )
                .then()
        )
    }

    @Test
    fun concurrentSubscriptionsRebuildTheProjectionInTheirOwnTransaction() {
        val builds = AtomicInteger()
        val rows: Flux<Tuple2<Long, String?>> =
            sql.createQuery(Book::class) {
                    builds.incrementAndGet()
                    orderBy(table.id)
                    select(table.id, table.subtitle)
                }
                .stream(1)
        assertEquals(0, builds.get())

        fun read(id: Long) =
            tx.execute { status ->
                    status.setRollbackOnly()
                    Mono.deferContextual { context ->
                            db.sql("update book set subtitle = $1 where id = $2")
                                .bind(0, context.get<String>("title"))
                                .bind(1, id)
                                .then()
                        }
                        .thenMany(rows)
                }
                .collectList()

        val results =
            await(
                Mono.zip(
                    read(1L).contextWrite { it.put("title", "first") },
                    read(2L).contextWrite { it.put("title", "second") },
                )
            )
        assertEquals(listOf(Tuple2(1L, "first"), Tuple2(2L, "DSL")), results.t1)
        assertEquals(listOf(Tuple2(1L, null), Tuple2(2L, "second")), results.t2)
        assertEquals(listOf(Tuple2(1L, null), Tuple2(2L, "DSL")), await(tx.transactional(rows).collectList()))
        assertEquals(3, builds.get())
    }

    @Test
    fun nullableScalarFailsOnANullRowAndDoesNotDropIt() {
        fun subtitle(id: Long): Flux<String> =
            sql.createQuery(Book::class) {
                    where(table.id eq id)
                    select(table.subtitle)
                }
                .stream()

        val failure = assertThrows(IllegalStateException::class.java) { await(tx.transactional(subtitle(1L)).single()) }
        assertTrue(failure.message.orEmpty().contains("NULL element"))
        assertEquals("DSL", await(tx.transactional(subtitle(2L)).single()))
    }

    @Test
    fun implicitSubQueryUsesTheTransactionOfEachSubscription() {
        var builds = 0
        val stores: Mono<List<Long>> =
            sql.executeQuery(BookStore::class, limit = 1) {
                builds++
                where(table.books { name eq "Jimmer" })
                select(table.id)
            }
        assertEquals(0, builds)
        val changed =
            tx.execute { status ->
                    status.setRollbackOnly()
                    db.sql("update book set store_id = 20 where id = 1").then().then(stores)
                }
                .single()
        assertEquals(listOf(20L), await(changed))
        assertEquals(listOf(10L), await(stores))
        assertEquals(2, builds)
    }

    @Test
    fun generatedSpecificationAndSubQueryLinkToTheReactiveStatement() {
        // Exercise the binary contract internally. A10 keeps applier.query out of the public DSL.
        val ids = javaClient.execute { client ->
            (client as ReactiveJSqlClientImplementor)
                .createQuery(ImmutableType.get(Book::class.java)) { statement, root ->
                    val args = KSpecificationArgs<Book>(PredicateApplier(statement))
                    BookSpecification(name = "Jimmer").applyTo(args)
                    args.where(
                        exists(
                            args.subQueries.forEntity(BookStore::class) {
                                where(table.id eq parentTable.storeId)
                                select(table.id)
                            }
                        )
                    )
                    root.select(args.table.id)
                }
                .execute()
        }
        assertEquals(listOf(1L), await(ids))
    }

    @Test
    fun subQueryCorrelatesWithItsParentTable() {
        val stores =
            sql.executeQuery(BookStore::class) {
                where(
                    exists(
                        subQueries.forEntity(Book::class) {
                            where(table.storeId eq parentTable.id, table.name eq "Kotlin")
                            select(table.id)
                        }
                    )
                )
                select(table.id)
            }
        assertEquals(listOf(20L), await(stores))
    }

    @Test
    fun generatedViewsAndTuplesPreserveNestedAndNullableValues() {
        val tuple: Mono<Tuple2<Long, String?>> =
            sql.createQuery(Book::class) {
                    where(table.id eq 1L)
                    select(table.id, table.subtitle)
                }
                .fetchOne()
        assertEquals(Tuple2(1L, null), await(tuple))
        val summary: Mono<BookSummary> =
            sql.createQuery(Book::class) {
                    where(table.id eq 1L)
                    select(table.fetch(BookSummary::class))
                }
                .fetchOneOrNull()
        assertEquals(10L, await(summary).store?.id)
        val subtitles: Mono<List<String?>> =
            sql.executeQuery(Book::class) {
                byName(null)
                select(table.subtitle)
            }
        assertEquals(listOf(null, "DSL"), await(subtitles))
    }

    @Test
    fun singleResultsCheckRowCountBeforeConvertingNullToEmpty() {
        val subtitles =
            sql.createQuery(Book::class) {
                byName(null)
                select(table.subtitle)
            }
        val missing = subtitles.offset(2)
        assertNull(await(subtitles.limit(1).fetchOne()))
        assertNull(await(subtitles.fetchFirst()))
        assertNull(await(missing.fetchFirstOrNull()))
        assertThrows(EmptyResultException::class.java) { await(missing.fetchOne()) }
        assertThrows(TooManyResultsException::class.java) { await(subtitles.fetchOneOrNull()) }
    }

    @Test
    fun pagesSlicesAndSetOperationsPreserveProjectionTypes() {
        val books =
            sql.createQuery(Book::class) {
                byName(null)
                select(table.fetchBy { name() })
            }
        val page: Page<Book> = await(books.fetchPage(1, 1))
        assertEquals(2L, page.totalRowCount)
        assertEquals("Kotlin", page.rows.single().name)
        val slice: Slice<Book> = await(books.fetchSlice(1, 0))
        assertEquals("Jimmer", slice.rows.single().name)
        assertFalse(slice.isTail)
        fun name(id: Long) =
            sql.createQuery(Book::class) {
                where(table.id eq id)
                select(table.name)
            }
        assertEquals(listOf("Jimmer"), await((name(1L) union name(1L)).execute()))
        assertEquals(listOf("Kotlin", "Kotlin"), await((name(2L) unionAll name(2L)).execute()))
    }

    @Test
    fun idLookupsAcceptKClassesAndGeneratedFetchers() {
        val fetcher = newFetcher(Book::class).by { name() }
        assertNull(await(sql.findById(Book::class, 99L)))
        assertEquals("Kotlin", await(sql.entities.findOneById(Book::class, 2L)).name)
        val books: Map<Long, Book> = await(sql.findMapByIds(fetcher, listOf(1L, 2L, 99L)))
        assertEquals(setOf(1L, 2L), books.keys)
        assertEquals("Jimmer", books.getValue(1L).name)
        assertFalse(isLoaded(books.getValue(1L), Book::subtitle))
    }
}
