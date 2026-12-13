package io.github.flynndi.jimmer.reactive.spring

import io.github.flynndi.jimmer.reactive.ReactiveBatchEntitySaveCommand
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand
import io.github.flynndi.jimmer.reactive.kt.ReactiveKDeleteCommandDsl
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSaveCommandDsl
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSaveCommandPartialDsl
import io.github.flynndi.jimmer.reactive.kt.runtime.KotlinMutationResults
import io.github.flynndi.jimmer.reactive.kt.runtime.configureKDelete
import io.github.flynndi.jimmer.reactive.kt.runtime.saveEntitiesKCommand
import io.github.flynndi.jimmer.reactive.kt.runtime.saveKCommand
import io.github.flynndi.jimmer.reactive.kt.runtime.saveOptions
import kotlin.reflect.KClass
import org.babyfish.jimmer.Input
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode
import org.babyfish.jimmer.sql.ast.mutation.SaveMode
import org.babyfish.jimmer.sql.fetcher.Fetcher
import org.babyfish.jimmer.sql.kt.ast.mutation.KBatchSaveResult
import org.babyfish.jimmer.sql.kt.ast.mutation.KDeleteResult
import org.babyfish.jimmer.sql.kt.ast.mutation.KSimpleSaveResult
import reactor.core.publisher.Mono

class ReactorKEntities internal constructor(private val client: ReactorJSqlClient, private val delegate: ReactorEntities) :
    ReactorKEntityOperations(client, delegate) {
    fun forUpdate(): ReactorKEntities = ReactorKEntities(client, delegate.forUpdate())

    fun delete(type: KClass<*>, id: Any, block: ReactiveKDeleteCommandDsl.() -> Unit = {}): Mono<KDeleteResult> =
        client
            .execute { it.entities.deleteCommand(type.java, id).configureKDelete(block).execute() }
            .map { KotlinMutationResults.wrap(it) }

    fun deleteAll(type: KClass<*>, ids: Iterable<*>, block: ReactiveKDeleteCommandDsl.() -> Unit = {}): Mono<KDeleteResult> {
        val input = ids.toList()
        return client
            .execute { it.entities.deleteAllCommand(type.java, input).configureKDelete(block).execute() }
            .map { KotlinMutationResults.wrap(it) }
    }
}

abstract class ReactorKEntityOperations
internal constructor(
    private val client: ReactorJSqlClient,
    private val delegate: ReactorEntities,
) {

    fun <E : Any> findById(type: KClass<E>, id: Any): Mono<E> = delegate.findById(type.java, id)

    fun <E : Any> findById(fetcher: Fetcher<E>, id: Any): Mono<E> = delegate.findById(fetcher, id)

    fun <E : Any> findOneById(type: KClass<E>, id: Any): Mono<E> = delegate.findOneById(type.java, id)

    fun <E : Any> findOneById(fetcher: Fetcher<E>, id: Any): Mono<E> = delegate.findOneById(fetcher, id)

    fun <E : Any> findByIds(type: KClass<E>, ids: Iterable<*>): Mono<List<E>> = delegate.findByIds(type.java, ids)

    fun <E : Any> findByIds(fetcher: Fetcher<E>, ids: Iterable<*>): Mono<List<E>> = delegate.findByIds(fetcher, ids)

    fun <ID, E : Any> findMapByIds(type: KClass<E>, ids: Iterable<ID>): Mono<Map<ID, E>> = delegate.findMapByIds(type.java, ids)

    fun <ID, E : Any> findMapByIds(fetcher: Fetcher<E>, ids: Iterable<ID>): Mono<Map<ID, E>> =
        delegate.findMapByIds(fetcher, ids)

    // Jimmer defaults explicit-mode shortcuts to MERGE and command builders to REPLACE.

    fun <E : Any> save(entity: E, block: (ReactiveKSaveCommandDsl.() -> Unit)? = null): Mono<KSimpleSaveResult<E>> =
        saveCommand(entity, block).execute()

    fun <E : Any> save(
        entity: E,
        mode: SaveMode,
        associatedMode: AssociatedSaveMode = AssociatedSaveMode.MERGE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null,
    ): Mono<KSimpleSaveResult<E>> = saveCommand(entity, mode, associatedMode, block).execute()

    fun <E : Any> saveCommand(
        entity: E,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null,
    ): ReactorKSimpleEntitySaveCommand<E> = ReactorKSimpleEntitySaveCommand(client) { it.entities.saveKCommand(entity, block) }

    fun <E : Any> saveCommand(
        entity: E,
        mode: SaveMode,
        associatedMode: AssociatedSaveMode = AssociatedSaveMode.REPLACE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null,
    ): ReactorKSimpleEntitySaveCommand<E> = saveCommand(entity, saveOptions(mode, associatedMode, block))

    fun <E : Any> save(
        input: Input<E>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null,
    ): Mono<KSimpleSaveResult<E>> = saveCommand(input, block).execute()

    fun <E : Any> save(
        input: Input<E>,
        mode: SaveMode,
        associatedMode: AssociatedSaveMode = AssociatedSaveMode.MERGE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null,
    ): Mono<KSimpleSaveResult<E>> = saveCommand(input, mode, associatedMode, block).execute()

    fun <E : Any> saveCommand(
        input: Input<E>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null,
    ): ReactorKSimpleEntitySaveCommand<E> =
        ReactorKSimpleEntitySaveCommand(client) { it.entities.saveKCommand(input.toEntity(), block) }

    fun <E : Any> saveCommand(
        input: Input<E>,
        mode: SaveMode,
        associatedMode: AssociatedSaveMode = AssociatedSaveMode.REPLACE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null,
    ): ReactorKSimpleEntitySaveCommand<E> = saveCommand(input, saveOptions(mode, associatedMode, block))

    fun <E : Any> saveEntities(
        entities: Iterable<E>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null,
    ): Mono<KBatchSaveResult<E>> = saveEntitiesCommand(entities, block).execute()

    fun <E : Any> saveEntities(
        entities: Iterable<E>,
        mode: SaveMode,
        associatedMode: AssociatedSaveMode = AssociatedSaveMode.MERGE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null,
    ): Mono<KBatchSaveResult<E>> = saveEntitiesCommand(entities, mode, associatedMode, block).execute()

    fun <E : Any> saveEntitiesCommand(
        entities: Iterable<E>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null,
    ): ReactorKBatchEntitySaveCommand<E> {
        val snapshot = entities.toList()
        return ReactorKBatchEntitySaveCommand(client) { it.entities.saveEntitiesKCommand(snapshot, block) }
    }

    fun <E : Any> saveEntitiesCommand(
        entities: Iterable<E>,
        mode: SaveMode,
        associatedMode: AssociatedSaveMode = AssociatedSaveMode.REPLACE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null,
    ): ReactorKBatchEntitySaveCommand<E> = saveEntitiesCommand(entities, saveOptions(mode, associatedMode, block))

    fun <E : Any> saveInputs(
        inputs: Iterable<Input<E>>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null,
    ): Mono<KBatchSaveResult<E>> = saveInputsCommand(inputs, block).execute()

    fun <E : Any> saveInputs(
        inputs: Iterable<Input<E>>,
        mode: SaveMode,
        associatedMode: AssociatedSaveMode = AssociatedSaveMode.MERGE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null,
    ): Mono<KBatchSaveResult<E>> = saveInputsCommand(inputs, mode, associatedMode, block).execute()

    fun <E : Any> saveInputsCommand(
        inputs: Iterable<Input<E>>,
        block: (ReactiveKSaveCommandDsl.() -> Unit)? = null,
    ): ReactorKBatchEntitySaveCommand<E> {
        val snapshot = inputs.toList()
        return ReactorKBatchEntitySaveCommand(client) { scoped ->
            scoped.entities.saveEntitiesKCommand(snapshot.map { it.toEntity() }, block)
        }
    }

    fun <E : Any> saveInputsCommand(
        inputs: Iterable<Input<E>>,
        mode: SaveMode,
        associatedMode: AssociatedSaveMode = AssociatedSaveMode.REPLACE,
        block: (ReactiveKSaveCommandPartialDsl.() -> Unit)? = null,
    ): ReactorKBatchEntitySaveCommand<E> = saveInputsCommand(inputs, saveOptions(mode, associatedMode, block))
}

class ReactorKSimpleEntitySaveCommand<E : Any>
internal constructor(
    private val client: ReactorJSqlClient,
    private val build: (ReactiveJSqlClient) -> ReactiveSimpleEntitySaveCommand<E>,
) {
    fun execute(fetcher: Fetcher<E>? = null): Mono<KSimpleSaveResult<E>> =
        client
            .execute {
                val command = build(it)
                if (fetcher == null) command.execute() else command.execute(fetcher)
            }
            .map { KotlinMutationResults.wrap(it) }
}

class ReactorKBatchEntitySaveCommand<E : Any>
internal constructor(
    private val client: ReactorJSqlClient,
    private val build: (ReactiveJSqlClient) -> ReactiveBatchEntitySaveCommand<E>,
) {
    fun execute(fetcher: Fetcher<E>? = null): Mono<KBatchSaveResult<E>> =
        client
            .execute {
                val command = build(it)
                if (fetcher == null) command.execute() else command.execute(fetcher)
            }
            .map { KotlinMutationResults.wrap(it) }
}
