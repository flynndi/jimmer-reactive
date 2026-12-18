package io.github.flynndi.jimmer.reactive.quarkus.it.mariadb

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
@TestProfile(MariaDbKotlinDatabaseTest.MariaDb::class)
class MariaDbKotlinDatabaseTest : KotlinDatabaseTest() {
    class MariaDb : KotlinDatabaseTest.Source("mariadb", NativeDatabases.MARIADB) {
        @Produces @Singleton fun books() = KotlinBookTable(DatabaseProduct.MARIADB, Book::class.java)
    }
}
