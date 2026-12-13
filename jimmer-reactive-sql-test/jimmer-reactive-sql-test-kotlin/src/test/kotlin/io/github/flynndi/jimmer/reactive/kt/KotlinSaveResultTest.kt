package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.kt.model.ReadingList
import io.github.flynndi.jimmer.reactive.kt.runtime.KotlinMutationResults
import org.babyfish.jimmer.meta.ImmutableType
import org.babyfish.jimmer.sql.ast.mutation.AffectedTable
import org.babyfish.jimmer.sql.ast.mutation.BatchSaveResult
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class KotlinSaveResultTest {
    @Test
    fun propertyReferencesResolveMiddleTableCountsSeparatelyFromEntityCounts() {
        val type = ImmutableType.get(ReadingList::class.java)
        val counts =
            mapOf(
                AffectedTable.of(type) to 1,
                AffectedTable.of(type.getProp("books")) to 2,
            )
        val batch = KotlinMutationResults.wrap(BatchSaveResult<ReadingList>(counts, emptyList()))
        assertEquals(1, batch.affectedRowCount(ReadingList::class))
        assertEquals(2, batch.affectedRowCount(ReadingList::books))
        assertEquals(0, batch.affectedRowCount(Book::class))
        assertEquals(3, batch.totalAffectedRowCount)
    }
}
