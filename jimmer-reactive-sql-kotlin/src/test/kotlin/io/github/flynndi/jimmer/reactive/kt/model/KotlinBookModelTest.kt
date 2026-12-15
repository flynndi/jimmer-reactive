package io.github.flynndi.jimmer.reactive.kt.model

import kotlin.reflect.KProperty1
import org.babyfish.jimmer.UnloadedException
import org.babyfish.jimmer.kt.isLoaded
import org.babyfish.jimmer.kt.new
import org.babyfish.jimmer.meta.ImmutableType
import org.babyfish.jimmer.sql.kt.ast.expression.KNonNullPropExpression
import org.babyfish.jimmer.sql.kt.ast.expression.KNullablePropExpression
import org.babyfish.jimmer.sql.kt.ast.table.KNonNullTable
import org.babyfish.jimmer.sql.kt.fetcher.newFetcher
import org.babyfish.jimmer.sql.runtime.EntityManager
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class KotlinBookModelTest {
    @Test
    fun applicationScanningIncludesSharedModelsButSkipsTestOnlyEntities() {
        val types = EntityManager.fromResources(null, null).getAllTypes("")
        assertTrue(ImmutableType.get(Book::class.java) in types)
        assertFalse(ImmutableType.get(ReadingList::class.java) in types)
    }

    @Test
    fun generatedPropertiesAndFetcherDescribeTheSelectedColumns() {
        val idExpression: KProperty1<KNonNullTable<Book>, KNonNullPropExpression<Long>> = KNonNullTable<Book>::id
        val nameExpression: KProperty1<KNonNullTable<Book>, KNonNullPropExpression<String>> = KNonNullTable<Book>::name
        val subtitleExpression: KProperty1<KNonNullTable<Book>, KNullablePropExpression<String>> = KNonNullTable<Book>::subtitle

        val summary = newFetcher(Book::class).by { name() }
        val details =
            newFetcher(Book::class).by {
                name()
                subtitle()
            }
        assertEquals(setOf(idExpression.name, nameExpression.name), summary.fieldMap.keys)
        assertEquals(setOf(idExpression.name, nameExpression.name, subtitleExpression.name), details.fieldMap.keys)
    }

    @Test
    fun assigningNullLoadsTheSubtitleOnTheNewBook() {
        val summary =
            new(Book::class).by {
                id = 1L
                name = "Jimmer"
            }
        val details = new(Book::class).by(summary) { subtitle = null }

        assertFalse(isLoaded(summary, Book::subtitle))
        assertThrows(UnloadedException::class.java) { summary.subtitle }
        assertTrue(isLoaded(details, Book::subtitle))
        assertNull(details.subtitle)
        assertEquals(summary.id, details.id)
        assertEquals(summary.name, details.name)
    }
}
