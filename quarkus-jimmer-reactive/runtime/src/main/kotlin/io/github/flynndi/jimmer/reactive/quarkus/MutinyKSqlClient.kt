package io.github.flynndi.jimmer.reactive.quarkus

import io.github.flynndi.jimmer.reactive.ReactiveConnection
import io.github.flynndi.jimmer.reactive.cache.ReactiveCaches
import io.github.flynndi.jimmer.reactive.kt.ReactiveKMutableRootQuery
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSaveCommandDsl
import io.github.flynndi.jimmer.reactive.kt.runtime.KotlinFilters
import io.github.flynndi.jimmer.reactive.kt.runtime.executeKQuery
import io.github.flynndi.jimmer.reactive.kt.runtime.saveKCommand
import io.smallrye.mutiny.Uni
import org.babyfish.jimmer.sql.ast.Selection
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult
import org.babyfish.jimmer.sql.fetcher.Fetcher
import org.babyfish.jimmer.sql.kt.filter.KFilterDsl
import kotlin.reflect.KClass

/** Kotlin DSL over the same data source and transaction as the injected Java client. */
class MutinyKSqlClient(private val client: MutinyJSqlClient) {

    val caches: ReactiveCaches
        get() = client.caches

    fun filters(block: KFilterDsl.() -> Unit): MutinyKSqlClient {
        val derived = client.filters(KotlinFilters.configure(block))
        return if (derived === client) this else MutinyKSqlClient(derived)
    }

    fun <E : Any, R> executeQuery(
        entityType: KClass<E>,
        block: ReactiveKMutableRootQuery<E>.() -> Selection<R>
    ): Uni<List<R>> = client.execute { it.executeKQuery(entityType, block) }

    fun <E : Any> findById(type: KClass<E>, id: Any): Uni<E?> =
        client.findById(type.java, id)

    fun <E : Any> findById(fetcher: Fetcher<E>, id: Any): Uni<E?> =
        client.findById(fetcher, id)

    fun <E : Any> save(entity: E): Uni<SimpleSaveResult<E>> = client.save(entity)

    fun <E : Any> save(entity: E, block: ReactiveKSaveCommandDsl<E>.() -> Unit): Uni<SimpleSaveResult<E>> =
        saveCommand(entity, block).execute()

    fun <E : Any> saveCommand(
        entity: E,
        block: ReactiveKSaveCommandDsl<E>.() -> Unit = {}
    ): MutinyKSimpleEntitySaveCommand<E> = MutinyKSimpleEntitySaveCommand(client, entity, block)

    fun <R> withConnection(
        connection: ReactiveConnection,
        block: (MutinyKSqlClient) -> Uni<R>
    ): Uni<R> = client.withConnection(connection) { block(MutinyKSqlClient(it)) }
}

class MutinyKSimpleEntitySaveCommand<E : Any> internal constructor(
    private val client: MutinyJSqlClient,
    private val entity: E,
    private val block: ReactiveKSaveCommandDsl<E>.() -> Unit
) {
    fun execute(fetcher: Fetcher<E>? = null): Uni<SimpleSaveResult<E>> = client.execute {
        val command = it.saveKCommand(entity, block)
        if (fetcher == null) command.execute() else command.execute(fetcher)
    }
}
