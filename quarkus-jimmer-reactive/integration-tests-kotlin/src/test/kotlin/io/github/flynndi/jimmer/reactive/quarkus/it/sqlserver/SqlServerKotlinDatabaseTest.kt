package io.github.flynndi.jimmer.reactive.quarkus.it.sqlserver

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
@TestProfile(SqlServerKotlinDatabaseTest.SqlServer::class)
class SqlServerKotlinDatabaseTest : KotlinDatabaseTest() {
    class SqlServer : KotlinDatabaseTest.Source("mssql", NativeDatabases.SQL_SERVER) {
        @Produces @Singleton fun books() = KotlinBookTable(DatabaseProduct.SQL_SERVER, Book::class.java)
    }
}
