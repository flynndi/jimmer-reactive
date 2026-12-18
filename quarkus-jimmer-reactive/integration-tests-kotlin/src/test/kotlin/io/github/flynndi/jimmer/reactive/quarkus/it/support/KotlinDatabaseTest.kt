package io.github.flynndi.jimmer.reactive.quarkus.it.support

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.github.flynndi.jimmer.reactive.testing.KotlinBookTable
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases
import io.quarkus.test.junit.QuarkusTestProfile
import io.quarkus.vertx.VertxContextSupport
import io.vertx.sqlclient.Pool
import jakarta.inject.Inject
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
            put("quarkus.datasource.<default>.devservices.enabled", "false")
            put("quarkus.datasource.<default>.db-kind", kind)
            put("quarkus.datasource.<default>.reactive.url", url)
            if (kind == "oracle") {
                put("quarkus.datasource.<default>.username", NativeDatabases.ORACLE_USER)
                put("quarkus.datasource.<default>.password", NativeDatabases.ORACLE_PASSWORD)
            }
        }
    }
}
