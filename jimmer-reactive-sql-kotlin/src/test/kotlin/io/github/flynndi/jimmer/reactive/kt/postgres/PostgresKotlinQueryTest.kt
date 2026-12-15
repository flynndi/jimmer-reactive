package io.github.flynndi.jimmer.reactive.kt.postgres

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.kt.*
import io.github.flynndi.jimmer.reactive.kt.model.*
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection
import kotlinx.coroutines.runBlocking
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.kt.ast.expression.exists
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class PostgresKotlinQueryTest : KotlinPostgresTestSupport() {
    @Test
    fun selectsStoresByTheirBooksAndReadsANullSubtitle() = runBlocking {
        execute("create temporary table book_store(id bigint)")
        execute("create temporary table book(id bigint, name text, subtitle text, store_id bigint)")
        execute("insert into pg_temp.book_store values (10), (20), (30)")
        execute("insert into pg_temp.book values (1, 'Jimmer', null, 10), (2, 'SQL', 'Volume 2', 20)")
        val client =
            ReactiveKSqlClient(
                ReactiveJSqlClient.newBuilder()
                    .setDialect(VertxPostgresDialect())
                    .setConnectionManager(VertxReactiveConnection.manager(pool))
                    .build()
            )

        val jimmerStores =
            client.executeQuery(BookStore::class) {
                where(table.books { name eq "Jimmer" })
                select(table.id)
            }
        assertEquals(listOf(10L), jimmerStores)
        val sqlStores =
            client.executeQuery(BookStore::class) {
                where(
                    exists(
                        subQueries.forEntity(Book::class) {
                            where(table.storeId eq parentTable.id, table.name eq "SQL")
                            select(table.id)
                        }
                    )
                )
                select(table.id)
            }
        assertEquals(listOf(20L), sqlStores)
        val subtitles: List<String?> =
            client.executeQuery(Book::class) {
                where(table.name eq "Jimmer")
                select(table.subtitle)
            }
        assertEquals(listOf<String?>(null), subtitles)
    }
}
