package io.github.flynndi.jimmer.reactive.spring.client

import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.kt.model.by
import io.github.flynndi.jimmer.reactive.kt.model.dto.BookInput
import org.babyfish.jimmer.sql.kt.fetcher.newFetcher
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class KotlinConsumerTest {

    @Test
    fun generatedModelAndOfficialDslUseOnlyReactiveSql() {
        val fetcher = newFetcher(Book::class).by { name() }
        assertEquals(setOf("id", "name"), fetcher.fieldMap.keys)
        assertEquals("Reactor", BookInput(name = "Reactor", subtitle = null).toEntity().name)
        val loader = javaClass.classLoader
        assertEquals(1, loader.getResources("org/babyfish/jimmer/sql/ast/table/spi/AbstractTypedTable.class").toList().size)
        assertEquals(0, loader.getResources("org/babyfish/jimmer/sql/JSqlClient.class").toList().size)
    }
}
