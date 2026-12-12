package io.github.flynndi.jimmer.reactive.quarkus

import io.github.flynndi.jimmer.reactive.ReactiveConnection
import io.github.flynndi.jimmer.reactive.cache.ReactiveCaches
import io.github.flynndi.jimmer.reactive.kt.ReactiveKMutableRootQuery
import io.github.flynndi.jimmer.reactive.kt.ReactiveKQuerySelection
import io.github.flynndi.jimmer.reactive.kt.runtime.KotlinFilters
import io.github.flynndi.jimmer.reactive.kt.ReactiveKMutableDelete
import io.github.flynndi.jimmer.reactive.kt.ReactiveKMutableUpdate
import io.github.flynndi.jimmer.reactive.kt.runtime.executeKDelete
import io.github.flynndi.jimmer.reactive.kt.runtime.executeKUpdate
import io.github.flynndi.jimmer.reactive.kt.runtime.createKQuery
import io.smallrye.mutiny.Uni
import org.babyfish.jimmer.sql.kt.filter.KFilterDsl
import kotlin.reflect.KClass

/** Kotlin DSL over the same data source and transaction as the injected Java client. */
class MutinyKSqlClient(private val client: MutinyJSqlClient) : MutinyKEntityOperations(client, client.entities) {

    val entities = MutinyKEntities(client, client.entities)

    val caches: ReactiveCaches
        get() = client.caches

    fun filters(block: KFilterDsl.() -> Unit): MutinyKSqlClient {
        val derived = client.filters(KotlinFilters.configure(block))
        return if (derived === client) this else MutinyKSqlClient(derived)
    }

    fun <E : Any, R> createQuery(
        entityType: KClass<E>,
        block: ReactiveKMutableRootQuery<E>.() -> ReactiveKQuerySelection<R>
    ): MutinyKConfigurableRootQuery<R> =
        MutinyKConfigurableRootQuery(client) { it.createKQuery(entityType, block) }

    fun <E : Any, R> executeQuery(
        entityType: KClass<E>,
        limit: Int? = null,
        block: ReactiveKMutableRootQuery<E>.() -> ReactiveKQuerySelection<R>
    ): Uni<List<R>> {
        val query = createQuery(entityType, block)
        return (if (limit == null) query else query.limit(limit)).execute()
    }

    fun <R> withConnection(
        connection: ReactiveConnection,
        block: (MutinyKSqlClient) -> Uni<R>
    ): Uni<R> = client.withConnection(connection) { block(MutinyKSqlClient(it)) }

    fun <E : Any> createUpdate(
        entityType: KClass<E>,
        block: ReactiveKMutableUpdate<E>.() -> Unit
    ): MutinyKExecutable<Int> = MutinyKExecutable { client.execute { it.executeKUpdate(entityType, block) } }

    fun <E : Any> executeUpdate(
        entityType: KClass<E>,
        block: ReactiveKMutableUpdate<E>.() -> Unit
    ): Uni<Int> = createUpdate(entityType, block).execute()

    fun <E : Any> createDelete(
        entityType: KClass<E>,
        block: ReactiveKMutableDelete<E>.() -> Unit
    ): MutinyKExecutable<Int> = MutinyKExecutable { client.execute { it.executeKDelete(entityType, block) } }

    fun <E : Any> executeDelete(
        entityType: KClass<E>,
        block: ReactiveKMutableDelete<E>.() -> Unit
    ): Uni<Int> = createDelete(entityType, block).execute()
}

fun interface MutinyKExecutable<R> {
    fun execute(): Uni<R>
}
