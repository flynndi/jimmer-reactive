package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.*
import io.github.flynndi.jimmer.reactive.di.ReactiveTransientResolverProvider
import io.github.flynndi.jimmer.reactive.kt.model.BookStore
import io.github.flynndi.jimmer.reactive.kt.model.fetchBy
import java.util.concurrent.CompletableFuture.completedFuture
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class KotlinTransientResolverTest {

    @Test
    fun fillsKspFetcherFieldsIncludingMissingNullableValues() = runBlocking {
        val db = QueryTestConnection()
        db.completeWith(1L, 2L)
        val resolver =
            ReactiveTransientResolver<Long, String> { ids, _ ->
                assertEquals(listOf(1L, 2L), ids.toList())
                completedFuture(mapOf(1L to "one"))
            }
        val client =
            ReactiveKSqlClient(
                ReactiveJSqlClient.newBuilder()
                    .setConnectionManager(ReactiveConnectionManager.of({ completedFuture(db) }, { completedFuture(null) }))
                    .setTransientResolverProvider(
                        object : ReactiveTransientResolverProvider {
                            override fun get(ref: String, client: ReactiveJSqlClient): ReactiveTransientResolver<*, *> {
                                assertEquals("displayName", ref)
                                return resolver
                            }
                        }
                    )
                    .build()
            )
        val stores = client.executeQuery(BookStore::class) { select(table.fetchBy { displayName() }) }
        assertEquals(listOf("one", null), stores.map { it.displayName })
    }
}
