package io.github.flynndi.jimmer.reactive.spring

import io.github.flynndi.jimmer.reactive.ReactiveConnection
import io.github.flynndi.jimmer.reactive.cache.ReactiveCaches
import io.github.flynndi.jimmer.reactive.kt.ReactiveKDeleteCommandDsl
import io.github.flynndi.jimmer.reactive.kt.ReactiveKMutableDelete
import io.github.flynndi.jimmer.reactive.kt.ReactiveKMutableRootQuery
import io.github.flynndi.jimmer.reactive.kt.ReactiveKMutableUpdate
import io.github.flynndi.jimmer.reactive.kt.ReactiveKQuerySelection
import io.github.flynndi.jimmer.reactive.kt.runtime.KotlinFilters
import io.github.flynndi.jimmer.reactive.kt.runtime.createKQuery
import io.github.flynndi.jimmer.reactive.kt.runtime.executeKDelete
import io.github.flynndi.jimmer.reactive.kt.runtime.executeKUpdate
import kotlin.reflect.KClass
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode
import org.babyfish.jimmer.sql.kt.ast.mutation.KDeleteResult
import org.babyfish.jimmer.sql.kt.filter.KFilterDsl
import reactor.core.publisher.Mono

/** Kotlin DSL over the same data source and transaction as the injected Java client. */
class ReactorKSqlClient(private val client: ReactorJSqlClient) : ReactorKEntityOperations(client, client.entities) {

    val entities = ReactorKEntities(client, client.entities)

    val caches: ReactiveCaches
        get() = client.caches

    fun filters(block: KFilterDsl.() -> Unit): ReactorKSqlClient {
        val derived = client.filters(KotlinFilters.configure(block))
        return if (derived === client) this else ReactorKSqlClient(derived)
    }

    fun <E : Any, R> createQuery(
        entityType: KClass<E>,
        block: ReactiveKMutableRootQuery<E>.() -> ReactiveKQuerySelection<R>
    ): ReactorKConfigurableRootQuery<R> =
        ReactorKConfigurableRootQuery(client) { it.createKQuery(entityType, block) }

    fun <E : Any, R> executeQuery(
        entityType: KClass<E>,
        limit: Int? = null,
        block: ReactiveKMutableRootQuery<E>.() -> ReactiveKQuerySelection<R>
    ): Mono<List<R>> {
        val query = createQuery(entityType, block)
        return (if (limit == null) query else query.limit(limit)).execute()
    }

    fun <R : Any> withConnection(
        connection: ReactiveConnection,
        block: (ReactorKSqlClient) -> Mono<R>
    ): Mono<R> = client.withConnection(connection) { block(ReactorKSqlClient(it)) }

    /** ID deletes bypass filters. The caller must authorize the IDs. */
    fun <E : Any> deleteById(type: KClass<E>, id: Any, mode: DeleteMode = DeleteMode.AUTO): Mono<KDeleteResult> =
        entities.delete(type, id) { setMode(mode) }

    fun <E : Any> deleteById(type: KClass<E>, id: Any, block: ReactiveKDeleteCommandDsl.() -> Unit) =
        entities.delete(type, id, block)

    fun <E : Any> deleteByIds(type: KClass<E>, ids: Iterable<*>, mode: DeleteMode = DeleteMode.AUTO): Mono<KDeleteResult> =
        entities.deleteAll(type, ids) { setMode(mode) }

    fun <E : Any> deleteByIds(type: KClass<E>, ids: Iterable<*>, block: ReactiveKDeleteCommandDsl.() -> Unit) =
        entities.deleteAll(type, ids, block)

    fun <E : Any> createUpdate(
        entityType: KClass<E>,
        block: ReactiveKMutableUpdate<E>.() -> Unit
    ): ReactorExecutable<Int> = ReactorExecutable { client.execute { it.executeKUpdate(entityType, block) } }

    fun <E : Any> executeUpdate(
        entityType: KClass<E>,
        block: ReactiveKMutableUpdate<E>.() -> Unit
    ): Mono<Int> = createUpdate(entityType, block).execute()

    fun <E : Any> createDelete(
        entityType: KClass<E>,
        block: ReactiveKMutableDelete<E>.() -> Unit
    ): ReactorExecutable<Int> = ReactorExecutable { client.execute { it.executeKDelete(entityType, block) } }

    fun <E : Any> executeDelete(
        entityType: KClass<E>,
        block: ReactiveKMutableDelete<E>.() -> Unit
    ): Mono<Int> = createDelete(entityType, block).execute()
}
