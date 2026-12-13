package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.kt.model.*
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.kt.ast.expression.exists
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class KotlinConfigurableQueryTest {

    @Test
    fun constructionUsesTheOfficialKotlinReceiverAndDefersExecution() = runBlocking {
        val first = QueryTestConnection()
        val second = QueryTestConnection()
        val query =
            first.client.createQuery(Book::class) {
                byName("Jimmer")
                select(table.name)
            }
        val limited = query.limit(5)
        assertNull(first.sql)
        first.completeWith("Jimmer")
        second.completeWith("Jimmer")
        assertEquals(
            limited.execute(),
            second.client.executeQuery(Book::class, limit = 5) {
                byName("Jimmer")
                select(table.name)
            },
        )
        assertEquals(first.sql, second.sql)
        assertEquals(first.variables, second.variables)
        assertEquals(listOf("%jimmer%", 5), first.variables)
        assertTrue(first.sql!!.contains("order by tb_1_.NAME asc, tb_1_.ID asc"))

        val unfiltered = QueryTestConnection()
        unfiltered.completeWith("Other")
        unfiltered.client.executeQuery(Book::class) {
            byName(null)
            select(table.name)
        }
        assertEquals("select tb_1_.NAME from BOOK tb_1_ order by tb_1_.NAME asc, tb_1_.ID asc", unfiltered.sql)
        assertTrue(unfiltered.variables.isEmpty())
    }

    @Test
    fun typedAndWildSubQueriesCaptureTheParentAndKeepArgumentOrder() = runBlocking {
        val db = QueryTestConnection()
        db.completeWith(7L)
        val ids =
            db.client.executeQuery(BookStore::class) {
                where +=
                    exists(
                        subQuery(Book::class) {
                            where(table.storeId eq parentTable.id, table.name eq "A")
                            select(table.id)
                        }
                    )
                where {
                    exists(
                        wildSubQuery(Book::class) {
                            where += table.storeId eq parentTable.id
                            where(table.name eq "B")
                        }
                    )
                }
                select(table.id)
            }
        assertEquals(listOf(7L), ids)
        assertEquals(listOf("A", "B"), db.variables)
        assertEquals(2, db.sql!!.split("STORE_ID = tb_1_.ID").size - 1)
    }

    @Test
    fun existenceProbesOmitSortingAndDrainPendingIoOnCancellation() = runBlocking {
        val db = QueryTestConnection()
        val query =
            db.client.createQuery(Book::class) {
                byName("Jimmer")
                select(table.name)
            }
        val job = launch(start = CoroutineStart.UNDISPATCHED) { query.exists() }
        assertTrue(db.sql!!.startsWith("select 1 from BOOK"))
        assertFalse(db.sql!!.contains("order by"))
        assertEquals(listOf("%jimmer%", 1), db.variables)
        job.cancelAndJoin()
        assertFalse(db.result.isDone)
        db.completeWith(1)
        assertTrue(job.isCancelled)
    }

    @Test
    fun cannotReturnTheProjectionOfAnotherClient() {
        val db = QueryTestConnection()
        lateinit var saved: ReactiveKQuerySelection<Long>
        db.client.createQuery(Book::class) { select(table.id).also { saved = it } }
        assertThrows(IllegalArgumentException::class.java) {
            QueryTestConnection().client.createQuery(Book::class) { saved }
        }
        assertNull(db.sql)
    }
}
