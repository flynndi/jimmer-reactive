package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.kt.model.*
import kotlinx.coroutines.runBlocking
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.kt.ast.expression.exists
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class KotlinSubQueryTest {

    @Test
    fun generatedAssociationPredicateUsesTheKotlinImplicitSubQuery() = runBlocking {
        val db = QueryTestConnection()
        db.completeWith(1L)
        val ids =
            db.client.executeQuery(BookStore::class) {
                where(table.books { name eq "GraphQL" })
                select(table.id)
            }

        assertEquals(listOf(1L), ids)
        assertEquals(
            "select tb_1_.ID from BOOK_STORE tb_1_ where exists(" +
                "select 1 from BOOK tb_2_ where tb_2_.STORE_ID = tb_1_.ID and tb_2_.NAME = ?)",
            db.sql,
        )
        assertEquals(listOf("GraphQL"), db.variables)
    }

    @Test
    fun specificationSubQueriesCanReferenceTheirParentTable() = runBlocking {
        val db = QueryTestConnection()
        db.completeWith(2L)
        val ids =
            db.client.executeQuery(BookStore::class) {
                val matchingBooks =
                    subQueries.forEntity(Book::class) {
                        where(table.storeId eq parentTable.id, table.name eq "Kotlin")
                        select(table.id)
                    }
                where(exists(matchingBooks))
                select(table.id)
            }

        assertEquals(listOf(2L), ids)
        assertEquals(
            "select tb_1_.ID from BOOK_STORE tb_1_ where exists(" +
                "select 1 from BOOK tb_2_ where tb_2_.STORE_ID = tb_1_.ID and tb_2_.NAME = ?)",
            db.sql,
        )
        assertEquals(listOf("Kotlin"), db.variables)
    }
}
