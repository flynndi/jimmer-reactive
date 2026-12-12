package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveBatchEntitySaveCommand
import io.github.flynndi.jimmer.reactive.ReactiveEntities
import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand
import io.github.flynndi.jimmer.reactive.kt.runtime.KotlinMutationResults
import io.github.flynndi.jimmer.reactive.kt.runtime.saveEntitiesKCommand
import io.github.flynndi.jimmer.reactive.kt.runtime.saveKCommand
import kotlin.reflect.KClass
import kotlinx.coroutines.future.await
import org.babyfish.jimmer.Input
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode
import org.babyfish.jimmer.sql.ast.mutation.SaveMode
import org.babyfish.jimmer.sql.fetcher.Fetcher
import org.babyfish.jimmer.sql.kt.ast.mutation.KBatchSaveResult
import org.babyfish.jimmer.sql.kt.ast.mutation.KSimpleSaveResult

class ReactiveKEntities internal constructor(private val delegate: ReactiveEntities) :
    ReactiveKEntityOperations(delegate) {
    fun forUpdate(): ReactiveKEntities = ReactiveKEntities(delegate.forUpdate())
}

abstract class ReactiveKEntityOperations internal constructor(private val delegate: ReactiveEntities) {

    suspend fun <E : Any> findById(type: KClass<E>, id: Any): E? =
        delegate.findById(type.java, id).await()

    suspend fun <E : Any> findById(fetcher: Fetcher<E>, id: Any): E? =
        delegate.findById(fetcher, id).await()

    suspend fun <E : Any> findOneById(type: KClass<E>, id: Any): E =
        delegate.findOneById(type.java, id).await()

    suspend fun <E : Any> findOneById(fetcher: Fetcher<E>, id: Any): E =
        delegate.findOneById(fetcher, id).await()

    suspend fun <E : Any> findByIds(type: KClass<E>, ids: Iterable<*>): List<E> =
        delegate.findByIds(type.java, ids).await()

    suspend fun <E : Any> findByIds(fetcher: Fetcher<E>, ids: Iterable<*>): List<E> =
        delegate.findByIds(fetcher, ids).await()

    suspend fun <ID, E : Any> findMapByIds(type: KClass<E>, ids: Iterable<ID>): Map<ID, E> =
        delegate.findMapByIds(type.java, ids).await()

    suspend fun <ID, E : Any> findMapByIds(fetcher: Fetcher<E>, ids: Iterable<ID>): Map<ID, E> =
        delegate.findMapByIds(fetcher, ids).await()

    // Jimmer defaults explicit-mode shortcuts to MERGE and command builders to REPLACE.

    suspend fun <E : Any> save(
        entity: E,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): KSimpleSaveResult<E> =
        saveCommand(entity, block).execute()

    suspend fun <E : Any> save(
        entity: E, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.MERGE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): KSimpleSaveResult<E> =
        saveCommand(entity, mode, associatedMode, block).execute()

    fun <E : Any> saveCommand(
        entity: E,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): ReactiveKSimpleEntitySaveCommand<E> =
        ReactiveKSimpleEntitySaveCommand(delegate.saveKCommand(entity, block))

    fun <E : Any> saveCommand(
        entity: E, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.REPLACE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): ReactiveKSimpleEntitySaveCommand<E> =
        saveCommand(entity) {
            setMode(mode)
            setAssociatedModeAll(associatedMode)
            block?.invoke(this)
        }

    suspend fun <E : Any> save(
        input: Input<E>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): KSimpleSaveResult<E> =
        saveCommand(input, block).execute()

    suspend fun <E : Any> save(
        input: Input<E>, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.MERGE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): KSimpleSaveResult<E> =
        saveCommand(input, mode, associatedMode, block).execute()

    fun <E : Any> saveCommand(
        input: Input<E>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): ReactiveKSimpleEntitySaveCommand<E> =
        ReactiveKSimpleEntitySaveCommand(delegate.saveKCommand(input.toEntity(), block))

    fun <E : Any> saveCommand(
        input: Input<E>, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.REPLACE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): ReactiveKSimpleEntitySaveCommand<E> =
        saveCommand(input) {
            setMode(mode)
            setAssociatedModeAll(associatedMode)
            block?.invoke(this)
        }

    suspend fun <E : Any> saveEntities(
        entities: Iterable<E>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): KBatchSaveResult<E> =
        saveEntitiesCommand(entities, block).execute()

    suspend fun <E : Any> saveEntities(
        entities: Iterable<E>, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.MERGE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): KBatchSaveResult<E> =
        saveEntitiesCommand(entities, mode, associatedMode, block).execute()

    fun <E : Any> saveEntitiesCommand(
        entities: Iterable<E>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): ReactiveKBatchEntitySaveCommand<E> =
        ReactiveKBatchEntitySaveCommand(delegate.saveEntitiesKCommand(entities, block))

    fun <E : Any> saveEntitiesCommand(
        entities: Iterable<E>, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.REPLACE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): ReactiveKBatchEntitySaveCommand<E> =
        saveEntitiesCommand(entities) {
            setMode(mode)
            setAssociatedModeAll(associatedMode)
            block?.invoke(this)
        }

    suspend fun <E : Any> saveInputs(
        inputs: Iterable<Input<E>>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): KBatchSaveResult<E> =
        saveInputsCommand(inputs, block).execute()

    suspend fun <E : Any> saveInputs(
        inputs: Iterable<Input<E>>, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.MERGE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): KBatchSaveResult<E> =
        saveInputsCommand(inputs, mode, associatedMode, block).execute()

    fun <E : Any> saveInputsCommand(
        input: Iterable<Input<E>>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null
    ): ReactiveKBatchEntitySaveCommand<E> =
        ReactiveKBatchEntitySaveCommand(delegate.saveEntitiesKCommand(input.map { it.toEntity() }, block))

    fun <E : Any> saveInputsCommand(
        inputs: Iterable<Input<E>>, mode: SaveMode, associatedMode: AssociatedSaveMode = AssociatedSaveMode.REPLACE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null
    ): ReactiveKBatchEntitySaveCommand<E> =
        saveInputsCommand(inputs) {
            setMode(mode)
            setAssociatedModeAll(associatedMode)
            block?.invoke(this)
        }
}

class ReactiveKSimpleEntitySaveCommand<E : Any> internal constructor(
    private val command: ReactiveSimpleEntitySaveCommand<E>
) {
    suspend fun execute(fetcher: Fetcher<E>? = null): KSimpleSaveResult<E> =
        KotlinMutationResults.wrap((if (fetcher == null) command.execute() else command.execute(fetcher)).await())
}

class ReactiveKBatchEntitySaveCommand<E : Any> internal constructor(
    private val command: ReactiveBatchEntitySaveCommand<E>
) {
    suspend fun execute(fetcher: Fetcher<E>? = null): KBatchSaveResult<E> =
        KotlinMutationResults.wrap((if (fetcher == null) command.execute() else command.execute(fetcher)).await())
}
