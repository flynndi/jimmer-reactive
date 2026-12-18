package io.github.flynndi.jimmer.reactive.quarkus.it.oracle

import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.quarkus.it.support.KotlinDatabaseTest
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct
import io.github.flynndi.jimmer.reactive.testing.KotlinBookTable
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases
import io.quarkus.test.junit.QuarkusTest
import io.quarkus.test.junit.TestProfile
import jakarta.enterprise.inject.Produces
import jakarta.inject.Singleton

@QuarkusTest
@TestProfile(OracleKotlinDatabaseTest.Oracle::class)
class OracleKotlinDatabaseTest : KotlinDatabaseTest() {
    class Oracle : KotlinDatabaseTest.Source("oracle", NativeDatabases.ORACLE) {
        @Produces @Singleton fun books() = KotlinBookTable(DatabaseProduct.ORACLE, Book::class.java)
    }
}
