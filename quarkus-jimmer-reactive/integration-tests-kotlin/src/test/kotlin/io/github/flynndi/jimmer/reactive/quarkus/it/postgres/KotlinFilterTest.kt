package io.github.flynndi.jimmer.reactive.quarkus.it.postgres

import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
import io.github.flynndi.jimmer.reactive.kt.model.BookStore
import io.github.flynndi.jimmer.reactive.kt.model.id
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.uni
import io.quarkus.reactive.datasource.ReactiveDataSource
import io.quarkus.test.junit.QuarkusTest
import io.quarkus.test.junit.TestProfile
import io.quarkus.vertx.VertxContextSupport
import io.vertx.sqlclient.Pool
import jakarta.inject.Inject
import java.time.Duration
import org.babyfish.jimmer.sql.kt.filter.KFilter
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

@QuarkusTest
@TestProfile(KotlinFilterProfile::class)
class KotlinFilterTest {
    @Inject lateinit var creations: KotlinFilterProfile.Creations
    @Inject @ReactiveDataSource("inventory") lateinit var pool: Pool
    @Inject @ReactiveDataSource("inventory") lateinit var kotlin: MutinyKSqlClient
    @Inject @ReactiveDataSource("inventory") lateinit var java: MutinyJSqlClient
    @Inject @ReactiveDataSource("inventory") lateinit var coroutine: ReactiveKSqlClient

    @Test
    fun allClientsUseOnlyTheKotlinFilterAndItsCorrelatedSubQuery() {
        val timeout = Duration.ofSeconds(10)
        pool
            .query(
                """
            create temporary table book_store(id bigint);
            create temporary table book(id bigint, name text, store_id bigint);
            insert into pg_temp.book_store values (10), (20);
            insert into pg_temp.book values (1, 'Jimmer', 10), (2, 'SQL', 20)
        """
            )
            .execute()
            .await(timeout)
        try {
            val ids = kotlin.executeQuery(BookStore::class) { select(table.id) }
            assertEquals(listOf(10L), ids.await().atMost(timeout))
            val unfiltered = kotlin.filters { disableByTypes(KFilter::class) }
            assertEquals(20L, unfiltered.findById(BookStore::class, 20L).await().atMost(timeout)?.id)
            assertNull(
                unfiltered.filters { enableByTypes(KFilter::class) }.findById(BookStore::class, 20L).await().atMost(timeout)
            )
            assertNull(java.findById(BookStore::class.java, 20L).await().atMost(timeout))
            pool.query("update pg_temp.book set store_id = 20 where id = 1").execute().await(timeout)
            assertEquals(listOf(20L), ids.await().atMost(timeout))
            assertEquals(20L, java.findById(BookStore::class.java, 20L).await().atMost(timeout)?.id)
            val filtered = VertxContextSupport.subscribeAndAwait {
                coroutine.uni { executeQuery(BookStore::class) { select(table.id) } }
            }
            assertEquals(listOf(20L), filtered)
            assertEquals(1, creations.kotlin.get())
            assertEquals(0, creations.java.get())
        } finally {
            pool.query("drop table pg_temp.book, pg_temp.book_store").execute().await(timeout)
        }
    }
}
