package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveConnection
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.future.await
import kotlinx.coroutines.future.future
import kotlinx.coroutines.supervisorScope
import org.babyfish.jimmer.meta.ImmutableType
import org.babyfish.jimmer.sql.ast.Selection
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult
import org.babyfish.jimmer.sql.fetcher.Fetcher
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor
import kotlin.reflect.KClass

class ReactiveKSqlClient(javaClient: ReactiveJSqlClient) {

    private val client = javaClient as? ReactiveJSqlClientImplementor
        ?: throw IllegalArgumentException("The client must implement the Jimmer reactive query runtime")

    /** Bind queries to the caller's connection until the block and its child coroutines complete. */
    suspend fun <R> withConnection(
        connection: ReactiveConnection,
        block: suspend CoroutineScope.(ReactiveKSqlClient) -> R
    ): R = supervisorScope {
        client.withConnection(connection) { bound ->
            future { block(ReactiveKSqlClient(bound)) }
        }.await()
    }

    suspend fun <E : Any, R> executeQuery(
        entityType: KClass<E>,
        block: ReactiveKMutableRootQuery<E>.() -> Selection<R>
    ): List<R> = client.executeQuery(ImmutableType.get(entityType.java)) { query ->
        ReactiveKMutableRootQuery<E>(query).block()
    }.await()

    suspend fun <E : Any> findById(type: KClass<E>, id: Any): E? =
        client.findById(type.java, id).await()

    suspend fun <E : Any> findById(fetcher: Fetcher<E>, id: Any): E? =
        client.findById(fetcher, id).await()

    suspend fun <E : Any> save(entity: E): SimpleSaveResult<E> =
        client.save(entity).await()
}
