package io.github.flynndi.jimmer.reactive.quarkus.it

import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct
import io.github.flynndi.jimmer.reactive.testing.KotlinBookTable
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases
import io.quarkus.test.junit.QuarkusTest
import io.quarkus.test.junit.QuarkusTestProfile
import io.quarkus.test.junit.TestProfile
import io.quarkus.vertx.VertxContextSupport
import io.vertx.sqlclient.Pool
import jakarta.enterprise.inject.Produces
import jakarta.inject.Inject
import jakarta.inject.Singleton
import java.time.Duration
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

abstract class KotlinDatabaseTest {

    @Inject lateinit var writer: MixedBookWriter
    @Inject lateinit var kotlin: MutinyKSqlClient
    @Inject lateinit var java: MutinyJSqlClient
    @Inject lateinit var pool: Pool
    @Inject lateinit var books: KotlinBookTable

    @Test
    fun bothClientsReadEachOthersKspBooksBeforeRollback() {
        val timeout = Duration.ofSeconds(15)
        pool.query(books.createSql()).execute().await(timeout)
        try {
            val rollback = IllegalStateException("roll back both books")
            val failure =
                assertThrows(IllegalStateException::class.java) {
                    VertxContextSupport.subscribeAndAwait<Void> { writer.writeBoth(kotlin, java, rollback) }
                }
            assertSame(rollback, failure)
            assertEquals(0, pool.query(books.selectSql()).execute().await(timeout).size())
        } finally {
            pool.query(books.dropSql()).execute().await(timeout)
        }
    }

    abstract class Source(private val kind: String, private val url: String) : QuarkusTestProfile {
        override fun getConfigOverrides() = buildMap {
            put("quarkus.datasource.\"inventory\".reactive", "false")
            put("quarkus.datasource.\"inventory\".devservices.enabled", "false")
            put("quarkus.datasource.devservices.enabled", "false")
            put("quarkus.datasource.db-kind", kind)
            put("quarkus.datasource.reactive.url", url)
            if (kind == "oracle") {
                put("quarkus.datasource.username", NativeDatabases.ORACLE_USER)
                put("quarkus.datasource.password", NativeDatabases.ORACLE_PASSWORD)
            }
        }
    }
}

@QuarkusTest
@TestProfile(MySqlKotlinDatabaseTest.MySql::class)
class MySqlKotlinDatabaseTest : KotlinDatabaseTest() {
    class MySql : KotlinDatabaseTest.Source("mysql", NativeDatabases.MYSQL) {
        @Produces @Singleton fun books() = KotlinBookTable(DatabaseProduct.MYSQL, Book::class.java)
    }
}

@QuarkusTest
@TestProfile(MariaDbKotlinDatabaseTest.MariaDb::class)
class MariaDbKotlinDatabaseTest : KotlinDatabaseTest() {
    class MariaDb : KotlinDatabaseTest.Source("mariadb", NativeDatabases.MARIADB) {
        @Produces @Singleton fun books() = KotlinBookTable(DatabaseProduct.MARIADB, Book::class.java)
    }
}

@QuarkusTest
@TestProfile(SqlServerKotlinDatabaseTest.SqlServer::class)
class SqlServerKotlinDatabaseTest : KotlinDatabaseTest() {
    class SqlServer : KotlinDatabaseTest.Source("mssql", NativeDatabases.SQL_SERVER) {
        @Produces @Singleton fun books() = KotlinBookTable(DatabaseProduct.SQL_SERVER, Book::class.java)
    }
}

@QuarkusTest
@TestProfile(OracleKotlinDatabaseTest.Oracle::class)
class OracleKotlinDatabaseTest : KotlinDatabaseTest() {
    class Oracle : KotlinDatabaseTest.Source("oracle", NativeDatabases.ORACLE) {
        @Produces @Singleton fun books() = KotlinBookTable(DatabaseProduct.ORACLE, Book::class.java)
    }
}
