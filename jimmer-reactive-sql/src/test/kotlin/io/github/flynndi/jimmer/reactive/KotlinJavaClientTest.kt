package io.github.flynndi.jimmer.reactive

import org.babyfish.jimmer.sql.model.BookTable
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Test
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletableFuture.completedFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.TimeUnit

class KotlinJavaClientTest {

    @Test
    fun countsBooksUsingTheAptGeneratedJavaTable() {
        val rows = CompletableFuture<ReactiveResultSet>()
        val connection = StubConnection()
        connection.onSelect = ReactiveExecutor { _, sql, args ->
            assertEquals("select count(tb_1_.ID) from BOOK tb_1_ where tb_1_.NAME = ?", sql)
            assertEquals(listOf("Learning GraphQL"), args)
            rows
        }
        val manager = ReactiveConnectionManager.of({ completedFuture(connection) }, { completedFuture(null) })
        val client = ReactiveJSqlClient.newBuilder().setConnectionManager(manager).build()

        val book = BookTable.`$`
        val counts: CompletionStage<List<Long>> = client.createQuery(book)
            .where(book.name().eq("Learning GraphQL"))
            .select(book.id().count())
            .execute()

        assertFalse(counts.toCompletableFuture().isDone)
        val countRow = ReactiveResultSet.Row(listOf(3L)::get)
        rows.complete(ReactiveResultSet(listOf(countRow)))
        assertEquals(listOf(3L), counts.toCompletableFuture().get(5, TimeUnit.SECONDS))
    }
}
