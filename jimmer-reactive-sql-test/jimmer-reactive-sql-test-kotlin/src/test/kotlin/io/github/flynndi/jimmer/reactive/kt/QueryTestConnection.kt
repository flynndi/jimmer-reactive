package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveConnection
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.ReactiveResultSet
import java.util.concurrent.CompletableFuture

internal class QueryTestConnection : ReactiveConnection {
    val result = CompletableFuture<ReactiveResultSet>()
    var sql: String? = null
        private set

    var variables: List<Any?> = emptyList()
        private set

    val client =
        ReactiveKSqlClient(
            ReactiveJSqlClient.newBuilder()
                .setConnectionManager(
                    ReactiveConnectionManager.of(
                        { CompletableFuture.completedFuture(this) },
                        { CompletableFuture.completedFuture(null) },
                    )
                )
                .build()
        )

    override fun select(sql: String, args: List<Any?>): CompletableFuture<ReactiveResultSet> {
        check(this.sql == null) { "Unexpected additional query: $sql" }
        this.sql = sql
        variables = args.toList()
        return result
    }

    override fun isTransactionActive() = false

    fun completeWith(vararg values: Any?) {
        result.complete(
            ReactiveResultSet(
                values.map { value ->
                    ReactiveResultSet.Row { index ->
                        require(index == 0) { "Expected a single projected column" }
                        value
                    }
                }
            )
        )
    }
}
