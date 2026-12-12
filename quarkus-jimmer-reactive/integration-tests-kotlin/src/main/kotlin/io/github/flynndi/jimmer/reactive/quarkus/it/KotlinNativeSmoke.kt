package io.github.flynndi.jimmer.reactive.quarkus.it

import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.kt.model.name
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.quarkus.reactive.datasource.ReactiveDataSource
import io.quarkus.runtime.QuarkusApplication
import io.quarkus.runtime.annotations.QuarkusMain
import io.vertx.sqlclient.Pool
import jakarta.enterprise.inject.Instance
import jakarta.inject.Inject
import java.time.Duration

@QuarkusMain(name = "kotlin-smoke")
class KotlinNativeSmoke : QuarkusApplication {
    @Inject @ReactiveDataSource("inventory") lateinit var clients: Instance<MutinyKSqlClient>
    @Inject @ReactiveDataSource("inventory") lateinit var pools: Instance<Pool>

    override fun run(vararg args: String): Int {
        val pool = pools.get()
        val sql = clients.get()
        val timeout = Duration.ofSeconds(10)
        // The inventory pool has one session, so only its client can see the temporary table.
        pool.query("""
            create temporary table book (
                id bigint primary key, name text not null, subtitle text, store_id bigint
            )
        """).execute().await()
        try {
            pool.query("insert into pg_temp.book(id, name) values (7, 'Stock')").execute().await()
            val book = sql.findById(Book::class, 7L).await().atMost(timeout)
            check(book?.name == "Stock") { "Expected the inventory book with ID 7" }
            val names = sql.executeQuery(Book::class) { select(table.name) }.await().atMost(timeout)
            check(names == listOf("Stock")) { "Unexpected inventory projection: $names" }
        } finally {
            pool.query("drop table if exists pg_temp.book").execute().await()
        }
        println("Native Kotlin KSP entity and projection queries passed on inventory")
        return 0
    }
}
