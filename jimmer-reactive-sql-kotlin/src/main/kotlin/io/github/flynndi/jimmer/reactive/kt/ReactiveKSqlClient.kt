package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveConnection
import io.github.flynndi.jimmer.reactive.cache.ReactiveCaches
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand
import io.github.flynndi.jimmer.reactive.kt.runtime.KotlinFilters
import io.github.flynndi.jimmer.reactive.kt.runtime.executeKQuery
import io.github.flynndi.jimmer.reactive.kt.runtime.saveKCommand
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.future.await
import kotlinx.coroutines.future.future
import kotlinx.coroutines.supervisorScope
import org.babyfish.jimmer.sql.ast.Selection
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult
import org.babyfish.jimmer.sql.fetcher.Fetcher
import org.babyfish.jimmer.sql.kt.filter.KFilterDsl
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor
import kotlin.reflect.KClass

class ReactiveKSqlClient(javaClient: ReactiveJSqlClient) {

    private val client = javaClient as? ReactiveJSqlClientImplementor
        ?: throw IllegalArgumentException("The client must implement the Jimmer reactive query runtime")

    val caches: ReactiveCaches
        get() = client.caches

    fun filters(block: KFilterDsl.() -> Unit): ReactiveKSqlClient {
        val derived = client.filters(KotlinFilters.configure(block))
        return if (derived === client) this else ReactiveKSqlClient(derived)
    }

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
    ): List<R> = client.executeKQuery(entityType, block).await()

    suspend fun <E : Any> findById(type: KClass<E>, id: Any): E? =
        client.findById(type.java, id).await()

    suspend fun <E : Any> findById(fetcher: Fetcher<E>, id: Any): E? =
        client.findById(fetcher, id).await()

    suspend fun <E : Any> save(entity: E): SimpleSaveResult<E> =
        client.save(entity).await()

    suspend fun <E : Any> save(entity: E, block: ReactiveKSaveCommandDsl<E>.() -> Unit): SimpleSaveResult<E> =
        saveCommand(entity, block).execute()

    fun <E : Any> saveCommand(
        entity: E,
        block: ReactiveKSaveCommandDsl<E>.() -> Unit = {}
    ): ReactiveKSimpleEntitySaveCommand<E> = ReactiveKSimpleEntitySaveCommand(client.saveKCommand(entity, block))
}

class ReactiveKSimpleEntitySaveCommand<E : Any> internal constructor(
    private val delegate: ReactiveSimpleEntitySaveCommand<E>
) {
    suspend fun execute(fetcher: Fetcher<E>? = null): SimpleSaveResult<E> =
        (if (fetcher == null) delegate.execute() else delegate.execute(fetcher)).await()
}
