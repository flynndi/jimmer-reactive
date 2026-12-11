package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.kt.model.*
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect
import io.vertx.pgclient.PgBuilder
import io.vertx.pgclient.PgConnectOptions
import io.vertx.sqlclient.PoolOptions
import kotlinx.coroutines.future.await
import kotlinx.coroutines.runBlocking
import org.babyfish.jimmer.sql.kt.ast.expression.exists
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Test

class PostgresKotlinQueryTest {
    @Test
    fun selectsStoresByTheirBooksAndReadsANullSubtitle() = runBlocking {
        val uri = System.getenv("JIMMER_TEST_PG_URI")
        if (uri.isNullOrBlank()) {
            check(!java.lang.Boolean.getBoolean("jimmer.test.requirePostgres")) { "-PrequirePostgres requires JIMMER_TEST_PG_URI" }
            assumeTrue(false, "Set JIMMER_TEST_PG_URI to run PostgreSQL tests")
        }
        val options = PgConnectOptions.fromUri(uri)
        System.getenv("JIMMER_TEST_PG_PASSWORD")?.let(options::setPassword)
        val pool = PgBuilder.pool().connectingTo(options).with(PoolOptions().setMaxSize(1)).build()
        try {
            suspend fun execute(sql: String) = pool.query(sql).execute().toCompletionStage().await()
            execute("create temporary table book_store(id bigint)")
            execute("create temporary table book(id bigint, name text, subtitle text, store_id bigint)")
            execute("insert into book_store values (10), (20), (30)")
            execute("insert into book values (1, 'Jimmer', null, 10), (2, 'SQL', 'Volume 2', 20)")
            val client = ReactiveKSqlClient(ReactiveJSqlClient.newBuilder()
                .setDialect(VertxPostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool)).build())

            val jimmerStores = client.executeQuery(BookStore::class) {
                where(table.books { name eq "Jimmer" })
                select(table.id)
            }
            assertEquals(listOf(10L), jimmerStores)
            val sqlStores = client.executeQuery(BookStore::class) {
                where(exists(subQueries.forEntity(Book::class) {
                    where(table.storeId eq parentTable.id, table.name eq "SQL")
                    select(table.id)
                }))
                select(table.id)
            }
            assertEquals(listOf(20L), sqlStores)
            val subtitles: List<String?> = client.executeQuery(Book::class) {
                where(table.name eq "Jimmer")
                select(table.subtitle)
            }
            assertEquals(listOf<String?>(null), subtitles)
        } finally {
            pool.close().toCompletionStage().await()
        }
    }
}
