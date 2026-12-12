package io.github.flynndi.jimmer.reactive.quarkus

import io.github.flynndi.jimmer.reactive.ReactiveBatchEntitySaveCommand
import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSaveCommandDsl
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSaveCommandPartialDsl
import io.github.flynndi.jimmer.reactive.kt.runtime.KotlinMutationResults
import io.github.flynndi.jimmer.reactive.kt.runtime.saveEntitiesKCommand
import io.github.flynndi.jimmer.reactive.kt.runtime.saveKCommand
import io.smallrye.mutiny.Uni
import kotlin.reflect.KClass
import org.babyfish.jimmer.Input
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode
import org.babyfish.jimmer.sql.ast.mutation.SaveMode
import org.babyfish.jimmer.sql.fetcher.Fetcher
import org.babyfish.jimmer.sql.kt.ast.mutation.KBatchSaveResult
import org.babyfish.jimmer.sql.kt.ast.mutation.KSimpleSaveResult

class MutinyKEntities internal constructor(private val client: MutinyJSqlClient, private val delegate: MutinyEntities) :
    MutinyKEntityOperations(client, delegate) {
    fun forUpdate(): MutinyKEntities = MutinyKEntities(client, delegate.forUpdate())
}

abstract class MutinyKEntityOperations internal constructor(private val client: MutinyJSqlClient, private val delegate: MutinyEntities) {

    fun <E : Any> findById(type: KClass<E>, id: Any): Uni<E?> =
        delegate.findById(type.java, id)

    fun <E : Any> findById(fetcher: Fetcher<E>, id: Any): Uni<E?> =
        delegate.findById(fetcher, id)

    fun <E : Any> findOneById(type: KClass<E>, id: Any): Uni<E> =
        delegate.findOneById(type.java, id)

    fun <E : Any> findOneById(fetcher: Fetcher<E>, id: Any): Uni<E> =
        delegate.findOneById(fetcher, id)

    fun <E : Any> findByIds(type: KClass<E>, ids: Iterable<*>): Uni<List<E>> =
        delegate.findByIds(type.java, ids)

    fun <E : Any> findByIds(fetcher: Fetcher<E>, ids: Iterable<*>): Uni<List<E>> =
        delegate.findByIds(fetcher, ids)

    fun <ID, E : Any> findMapByIds(type: KClass<E>, ids: Iterable<ID>): Uni<Map<ID, E>> =
        delegate.findMapByIds(type.java, ids)

    fun <ID, E : Any> findMapByIds(fetcher: Fetcher<E>, ids: Iterable<ID>): Uni<Map<ID, E>> =
        delegate.findMapByIds(fetcher, ids)

    // Jimmer defaults explicit-mode shortcuts to MERGE and command builders to REPLACE.

    fun <E : Any> save(entity: E, block: (ReactiveKSaveCommandDsl.() -> Unit)? = null): Uni<KSimpleSaveResult<E>> =
        saveCommand(entity, block).execute()

    fun <E : Any> save(
        entity: E, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.MERGE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): Uni<KSimpleSaveResult<E>> =
        saveCommand(entity, mode, associatedMode, block).execute()

    fun <E : Any> saveCommand(
        entity: E,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): MutinyKSimpleEntitySaveCommand<E> =
        MutinyKSimpleEntitySaveCommand(client) { it.entities.saveKCommand(entity, block) }

    fun <E : Any> saveCommand(
        entity: E, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.REPLACE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): MutinyKSimpleEntitySaveCommand<E> =
        saveCommand(entity) {
            setMode(mode)
            setAssociatedModeAll(associatedMode)
            block?.invoke(this)
        }

    fun <E : Any> save(
        input: Input<E>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): Uni<KSimpleSaveResult<E>> =
        saveCommand(input, block).execute()

    fun <E : Any> save(
        input: Input<E>, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.MERGE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): Uni<KSimpleSaveResult<E>> =
        saveCommand(input, mode, associatedMode, block).execute()

    fun <E : Any> saveCommand(
        input: Input<E>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): MutinyKSimpleEntitySaveCommand<E> =
        MutinyKSimpleEntitySaveCommand(client) { it.entities.saveKCommand(input.toEntity(), block) }

    fun <E : Any> saveCommand(
        input: Input<E>, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.REPLACE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): MutinyKSimpleEntitySaveCommand<E> =
        saveCommand(input) {
            setMode(mode)
            setAssociatedModeAll(associatedMode)
            block?.invoke(this)
        }

    fun <E : Any> saveEntities(
        entities: Iterable<E>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): Uni<KBatchSaveResult<E>> =
        saveEntitiesCommand(entities, block).execute()

    fun <E : Any> saveEntities(
        entities: Iterable<E>, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.MERGE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): Uni<KBatchSaveResult<E>> =
        saveEntitiesCommand(entities, mode, associatedMode, block).execute()

    fun <E : Any> saveEntitiesCommand(
        entities: Iterable<E>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): MutinyKBatchEntitySaveCommand<E> =
        MutinyKBatchEntitySaveCommand(client) { it.entities.saveEntitiesKCommand(entities, block) }

    fun <E : Any> saveEntitiesCommand(
        entities: Iterable<E>, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.REPLACE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): MutinyKBatchEntitySaveCommand<E> =
        saveEntitiesCommand(entities) {
            setMode(mode)
            setAssociatedModeAll(associatedMode)
            block?.invoke(this)
        }

    fun <E : Any> saveInputs(
        inputs: Iterable<Input<E>>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): Uni<KBatchSaveResult<E>> =
        saveInputsCommand(inputs, block).execute()

    fun <E : Any> saveInputs(
        inputs: Iterable<Input<E>>, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.MERGE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): Uni<KBatchSaveResult<E>> =
        saveInputsCommand(inputs, mode, associatedMode, block).execute()

    fun <E : Any> saveInputsCommand(
        input: Iterable<Input<E>>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): MutinyKBatchEntitySaveCommand<E> =
        MutinyKBatchEntitySaveCommand(client) { it.entities.saveEntitiesKCommand(input.map { it.toEntity() }, block) }

    fun <E : Any> saveInputsCommand(
        inputs: Iterable<Input<E>>, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.REPLACE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): MutinyKBatchEntitySaveCommand<E> =
        saveInputsCommand(inputs) {
            setMode(mode)
            setAssociatedModeAll(associatedMode)
            block?.invoke(this)
        }
}

class MutinyKSimpleEntitySaveCommand<E : Any> internal constructor(
    private val client: MutinyJSqlClient,
    private val build: (io.github.flynndi.jimmer.reactive.ReactiveJSqlClient) -> ReactiveSimpleEntitySaveCommand<E>
) {
    fun execute(fetcher: Fetcher<E>? = null): Uni<KSimpleSaveResult<E>> =
        client.execute {
            val command = build(it)
            if (fetcher == null) command.execute() else command.execute(fetcher)
        }.map { KotlinMutationResults.wrap(it) }
}

class MutinyKBatchEntitySaveCommand<E : Any> internal constructor(
    private val client: MutinyJSqlClient,
    private val build: (io.github.flynndi.jimmer.reactive.ReactiveJSqlClient) -> ReactiveBatchEntitySaveCommand<E>
) {
    fun execute(fetcher: Fetcher<E>? = null): Uni<KBatchSaveResult<E>> =
        client.execute {
            val command = build(it)
            if (fetcher == null) command.execute() else command.execute(fetcher)
        }.map { KotlinMutationResults.wrap(it) }
}
