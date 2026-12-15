package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.kt.model.id
import io.github.flynndi.jimmer.reactive.kt.model.name
import io.github.flynndi.jimmer.reactive.kt.model.subtitle
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.kt.ast.expression.ilike
import org.babyfish.jimmer.sql.kt.ast.expression.isNull
import org.babyfish.jimmer.sql.kt.ast.expression.value
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class KotlinCoroutineQueryTest {
    @Test
    fun resumesWithNullableValuesAfterTheDriverReturns() = runBlocking {
        val db = QueryTestConnection()
        val query =
            async(start = CoroutineStart.UNDISPATCHED) {
                db.client.executeQuery(Book::class) {
                    where(table.name eq "Jimmer")
                    select(table.subtitle)
                }
            }

        assertEquals("select tb_1_.SUBTITLE from BOOK tb_1_ where tb_1_.NAME = ?", db.sql)
        assertEquals(listOf("Jimmer"), db.variables)
        assertFalse(query.isCompleted)
        db.completeWith(null, "Volume 2")
        val subtitles: List<String?> = query.await()
        assertEquals(listOf(null, "Volume 2"), subtitles)
    }

    @Test
    fun rendersKotlinLiteralAndCaseInsensitivePredicate() = runBlocking {
        val db = QueryTestConnection()
        db.completeWith("match")
        val labels =
            db.client.executeQuery(Book::class) {
                where(table.name ilike "Jimmer", table.subtitle.isNull())
                select(value("match"))
            }

        assertEquals(listOf("match"), labels)
        assertEquals("select ? from BOOK tb_1_ where lower(tb_1_.NAME) like ? and tb_1_.SUBTITLE is null", db.sql)
        assertEquals(listOf("match", "%jimmer%"), db.variables)
    }

    @Test
    fun propagatesTheDriverFailureAfterSuspending() = runBlocking {
        val db = QueryTestConnection()
        val query =
            async(start = CoroutineStart.UNDISPATCHED) {
                runCatching { db.client.executeQuery(Book::class) { select(table.id) } }
            }

        assertFalse(query.isCompleted)
        db.result.completeExceptionally(IllegalStateException("database unavailable"))
        val failure = assertInstanceOf(IllegalStateException::class.java, query.await().exceptionOrNull())
        assertEquals("database unavailable", failure.message)
    }
}
