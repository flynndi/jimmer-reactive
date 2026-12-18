package io.github.flynndi.jimmer.reactive.spring.postgres.client

import io.github.flynndi.jimmer.reactive.kt.model.*
import io.github.flynndi.jimmer.reactive.kt.model.dto.BookInput
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection
import io.github.flynndi.jimmer.reactive.spring.postgres.support.PostgresKotlinTestSupport
import org.babyfish.jimmer.kt.isLoaded
import org.babyfish.jimmer.kt.new
import org.babyfish.jimmer.sql.DissociateAction
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.MERGE
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode
import org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY
import org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.kt.ast.mutation.KBatchSaveResult
import org.babyfish.jimmer.sql.kt.ast.mutation.KDeleteResult
import org.babyfish.jimmer.sql.kt.ast.mutation.KSimpleSaveResult
import org.babyfish.jimmer.sql.kt.fetcher.newFetcher
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono

internal class ReactorKMutationTest : PostgresKotlinTestSupport() {

    @Test
    fun kspInputAndEntityCommandsUseTheSubscriberTransactionAndFetcher() {
        val inserted: KSimpleSaveResult<Book> = await(sql.entities.save(BookInput("first", "v1"), INSERT_ONLY))
        assertTrue(inserted.isAccepted)
        assertEquals(1, inserted.affectedRowCount(Book::class))
        val id = inserted.modifiedEntity.id
        val patch =
            new(Book::class).by {
                this.id = id
                name = "renamed"
            }
        var configurations = 0
        val update =
            sql.saveCommand(patch) {
                    configurations++
                    setMode(UPDATE_ONLY)
                    setTransactionRequired(true)
                    setSaveReturningEnabled()
                    setSaveResultReadsAllProperties()
                }
                .execute(newFetcher(Book::class).by { subtitle() })
        assertEquals(0, configurations)
        assertThrows(IllegalStateException::class.java) { await(update) }
        assertEquals("first", await(sql.findOneById(Book::class, id)).name)
        val saved = await(tx.transactional(update))
        assertSame(patch, saved.originalEntity)
        assertEquals("v1", saved.modifiedEntity.subtitle)
        assertFalse(isLoaded(saved.modifiedEntity, Book::name))
        assertEquals("renamed", await(sql.findOneById(Book::class, id)).name)
        assertEquals(2, configurations)
    }

    @Test
    fun onlyExplicitModeShortcutsDefaultToMerge() {
        seedStore()
        val store =
            new(BookStore::class).by {
                id = 10L
                books = listOf(new(Book::class).by { id = 1L })
            }
        val fetcher = newFetcher(BookStore::class).by { books { name() } }
        fun size() = await(sql.findOneById(fetcher, 10L)).books.size
        fun reset() = await(db.sql("update book set store_id = 10").then())
        await(sql.save(store, UPDATE_ONLY))
        await(sql.saveCommand(store, UPDATE_ONLY, MERGE).execute())
        assertEquals(2, size())
        await(sql.saveCommand(store, UPDATE_ONLY).execute())
        assertEquals(1, size())
        reset()
        await(sql.save(store))
        assertEquals(1, size())
        reset()
        await(sql.saveEntities(listOf(store), UPDATE_ONLY))
        assertEquals(2, size())
        val result = await(sql.saveEntitiesCommand(listOf(store), UPDATE_ONLY).execute())
        assertEquals(1, result.affectedRowCount(Book::class))
        assertEquals(1, size())
    }

    @Test
    fun inputOrderAndGeneratedIdsSurviveResubscriptionWithASinglePassIterable() {
        val inputs = listOf(BookInput("z"), BookInput("a", "subtitle"))
        val iterator = inputs.iterator()
        val save = sql.saveInputsCommand(Iterable { iterator }, INSERT_ONLY).execute()
        repeat(2) {
            val result: KBatchSaveResult<Book> = await(save)
            assertEquals(2, result.totalAffectedRowCount)
            assertEquals(inputs.map { it.name }, result.items.map { it.originalEntity.name })
            assertEquals(inputs.map { it.name }, result.items.map { it.modifiedEntity.name })
            assertTrue(result.items.all { it.isAccepted })
            val ids = result.items.map { it.modifiedEntity.id }
            val removed = await(sql.deleteByIds(Book::class, ids + ids.first(), DeleteMode.PHYSICAL))
            assertEquals(2, removed.affectedRowCount(Book::class))
        }
    }

    @Test
    fun deleteConfigurationOverridesTheModelDissociationRule() {
        seedStore()
        val delete: Mono<KDeleteResult> =
            sql.deleteById(BookStore::class, 10L) {
                setDissociateAction(Book::store, DissociateAction.DELETE)
                setTransactionRequired(true)
            }
        assertThrows(IllegalStateException::class.java) { await(delete) }
        val result = await(tx.transactional(delete))
        assertEquals(1, result.affectedRowCount(BookStore::class))
        assertEquals(2, result.affectedRowCount(Book::class))
        assertEquals(0, await(tx.transactional(delete)).totalAffectedRowCount)
    }

    @Test
    fun conditionalWritesRebuildPredicatesForEachSubscription() {
        val id = await(sql.save(BookInput("before"))).modifiedEntity.id
        var revisions = 0
        val update =
            sql.createUpdate(Book::class) {
                    set(table.name, "v" + ++revisions)
                    where(table.id eq id)
                }
                .execute()
        assertEquals(0, revisions)
        repeat(2) {
            assertEquals(1, await(update))
            assertEquals("v" + (it + 1), await(sql.findOneById(Book::class, id)).name)
        }
        assertEquals(
            1,
            await(
                sql.executeUpdate(Book::class) {
                    set(table.subtitle, table.name)
                    where(table.id eq id)
                }
            ),
        )
        assertEquals("v2", await(sql.findOneById(Book::class, id)).subtitle)
        assertEquals(1, await(sql.executeDelete(Book::class) { where(table.id eq id) }))
        assertEquals(0, await(sql.createDelete(Book::class) { where(table.id eq id) }.execute()))
    }

    @Test
    fun derivedOperationsExpireEvenWhileTheCallerKeepsTheConnectionOpen() {
        val raw = await(Mono.from(factory.create()))
        try {
            await(Mono.from(raw.beginTransaction()))
            val connection = R2dbcReactiveConnection(raw)
            lateinit var leakedQuery: Mono<List<String>>
            lateinit var leakedWrite: Mono<Int>
            val saved =
                await(
                    sql.withConnection(connection) { bound ->
                        leakedQuery = bound.executeQuery(Book::class) { select(table.name) }
                        leakedWrite = bound.createDelete(Book::class) { where(table.name eq "pending") }.execute()
                        bound.save(BookInput("pending"))
                    }
                )
            assertThrows(IllegalStateException::class.java) { await(leakedQuery) }
            assertThrows(IllegalStateException::class.java) { await(leakedWrite) }
            val id = saved.modifiedEntity.id
            val row = await(sql.withConnection(connection) { it.findOneById(Book::class, id) })
            assertEquals("pending", row.name)
            await(Mono.from(raw.rollbackTransaction()))
            assertNull(await(sql.findById(Book::class, id)))
        } finally {
            await(Mono.from(raw.close()))
        }
    }

    private fun seedStore() {
        await(
            db.sql(
                    """
                    insert into book_store(id) values (10);
                    insert into book(name, store_id) values ('one', 10), ('two', 10)
                    """
                        .trimIndent()
                )
                .then()
        )
    }
}
