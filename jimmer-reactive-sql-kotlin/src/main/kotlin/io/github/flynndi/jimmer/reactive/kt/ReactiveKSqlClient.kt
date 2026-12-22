package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveConnection
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.cache.ReactiveCaches
import io.github.flynndi.jimmer.reactive.kt.runtime.KotlinFilters
import io.github.flynndi.jimmer.reactive.kt.runtime.createKQuery
import io.github.flynndi.jimmer.reactive.kt.runtime.executeKDelete
import io.github.flynndi.jimmer.reactive.kt.runtime.executeKUpdate
import kotlin.reflect.KClass
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.future.await
import kotlinx.coroutines.future.future
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.withContext
import org.babyfish.jimmer.sql.kt.filter.KFilterDsl
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor

class ReactiveKSqlClient(javaClient: ReactiveJSqlClient) : ReactiveKEntityOperations(javaClient.entities) {

    val entities = ReactiveKEntities(javaClient.entities)

    private val client =
        javaClient as? ReactiveJSqlClientImplementor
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
        block: suspend CoroutineScope.(ReactiveKSqlClient) -> R,
    ): R = supervisorScope {
        val result =
            client.withConnection(connection) { bound ->
                future { block(ReactiveKSqlClient(bound)) }
            }
        // The block stays cancellable. Cancelling result would hide pending cursor cleanup from the caller.
        withContext(NonCancellable) { result.await() }
    }

    fun <E : Any, R> createQuery(
        entityType: KClass<E>,
        block: ReactiveKMutableRootQuery<E>.() -> ReactiveKQuerySelection<R>,
    ): ReactiveKConfigurableRootQuery<R> =
        ReactiveKConfigurableRootQuery(client.createKQuery(entityType, block), client.defaultBatchSize)

    suspend fun <E : Any, R> executeQuery(
        entityType: KClass<E>,
        limit: Int? = null,
        block: ReactiveKMutableRootQuery<E>.() -> ReactiveKQuerySelection<R>,
    ): List<R> {
        val query = createQuery(entityType, block)
        return (if (limit == null) query else query.limit(limit)).execute()
    }

    fun <E : Any> createUpdate(
        entityType: KClass<E>,
        block: ReactiveKMutableUpdate<E>.() -> Unit,
    ): ReactiveKExecutable<Int> = ReactiveKExecutable { client.executeKUpdate(entityType, block).await() }

    suspend fun <E : Any> executeUpdate(
        entityType: KClass<E>,
        block: ReactiveKMutableUpdate<E>.() -> Unit,
    ): Int = createUpdate(entityType, block).execute()

    fun <E : Any> createDelete(
        entityType: KClass<E>,
        block: ReactiveKMutableDelete<E>.() -> Unit,
    ): ReactiveKExecutable<Int> = ReactiveKExecutable { client.executeKDelete(entityType, block).await() }

    suspend fun <E : Any> executeDelete(
        entityType: KClass<E>,
        block: ReactiveKMutableDelete<E>.() -> Unit,
    ): Int = createDelete(entityType, block).execute()
}

fun interface ReactiveKExecutable<R> {
    suspend fun execute(): R
}
