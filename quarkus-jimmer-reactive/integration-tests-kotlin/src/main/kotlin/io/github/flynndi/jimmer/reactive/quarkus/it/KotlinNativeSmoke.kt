package io.github.flynndi.jimmer.reactive.quarkus.it

import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.kt.model.id
import io.github.flynndi.jimmer.reactive.kt.model.name
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.uni
import io.quarkus.arc.profile.IfBuildProfile
import io.quarkus.reactive.datasource.ReactiveDataSource
import io.quarkus.runtime.QuarkusApplication
import io.quarkus.runtime.annotations.QuarkusMain
import io.quarkus.vertx.VertxContextSupport
import io.vertx.sqlclient.Pool
import jakarta.enterprise.inject.Instance
import jakarta.inject.Inject
import jakarta.inject.Singleton
import java.time.Duration
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.kt.filter.KFilter
import org.babyfish.jimmer.sql.kt.filter.KFilterArgs

@Singleton
@IfBuildProfile("prod")
@ReactiveDataSource("inventory")
class InventoryBooks : KFilter<Book> {
    override fun filter(args: KFilterArgs<Book>) {
        args.where(args.table.id eq 7L)
    }
}

@QuarkusMain(name = "kotlin-smoke")
class KotlinNativeSmoke : QuarkusApplication {
    @Inject @ReactiveDataSource("inventory") lateinit var clients: Instance<MutinyKSqlClient>
    @Inject @ReactiveDataSource("inventory") lateinit var coroutines: Instance<ReactiveKSqlClient>
    @Inject @ReactiveDataSource("inventory") lateinit var pools: Instance<Pool>

    override fun run(vararg args: String): Int {
        val pool = pools.get()
        val sql = clients.get()
        val timeout = Duration.ofSeconds(10)
        // The inventory pool has one session, so only its client can see the temporary table.
        pool
            .query(
                """
            create temporary table book (
                id bigint primary key, name text not null, subtitle text, store_id bigint
            )
        """
            )
            .execute()
            .await()
        try {
            pool.query("insert into pg_temp.book(id, name) values (7, 'Stock'), (8, 'Hidden')").execute().await()
            val book = sql.findById(Book::class, 7L).await().atMost(timeout)
            check(book?.name == "Stock") { "Expected the inventory book with ID 7" }
            check(sql.findById(Book::class, 8L).await().atMost(timeout) == null) { "Missing Kotlin filter" }
            val names = sql.executeQuery(Book::class) { select(table.name) }.await().atMost(timeout)
            check(names == listOf("Stock")) { "Unexpected inventory projection: $names" }
            val suspended = VertxContextSupport.subscribeAndAwait {
                coroutines.get().uni {
                    check(findById(Book::class, 7L)?.name == "Stock")
                    executeQuery(Book::class) { select(table.name) }
                }
            }
            check(suspended == names) { "Unexpected coroutine projection: $suspended" }
        } finally {
            pool.query("drop table if exists pg_temp.book").execute().await()
        }
        println("Native Kotlin Mutiny and coroutine KSP queries passed on inventory")
        return 0
    }
}
