package io.github.flynndi.jimmer.reactive.quarkus.it.config

import io.quarkus.test.junit.QuarkusTest
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

@QuarkusTest
class KotlinClasspathTest {
    @Test
    fun usesTheOfficialKotlinDslWithOnlyReactiveSql() {
        val loader = Thread.currentThread().contextClassLoader
        assertNotNull(loader.getResource("org/babyfish/jimmer/sql/kt/ast/table/KNonNullTable.class"))
        assertNull(loader.getResource("org/babyfish/jimmer/sql/JSqlClient.class"))
        assertEquals(1, loader.getResources("org/babyfish/jimmer/sql/ast/table/Table.class").toList().size)
    }
}
