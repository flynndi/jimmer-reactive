package io.github.flynndi.jimmer.reactive.kt.runtime

import io.github.flynndi.jimmer.reactive.ReactiveBatchEntitySaveCommand
import io.github.flynndi.jimmer.reactive.ReactiveEntities
import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSaveCommandDsl
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSaveCommandPartialDsl
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode
import org.babyfish.jimmer.sql.ast.mutation.SaveMode

fun saveOptions(
    mode: SaveMode,
    associatedMode: AssociatedSaveMode,
    block: (ReactiveKSaveCommandPartialDsl.() -> Unit)?,
): ReactiveKSaveCommandDsl.() -> Unit = {
    setMode(mode)
    setAssociatedModeAll(associatedMode)
    block?.invoke(this)
}

fun <E : Any> ReactiveEntities.saveKCommand(
    entity: E,
    block: (ReactiveKSaveCommandDsl.() -> Unit)?,
): ReactiveSimpleEntitySaveCommand<E> {
    var command = saveCommand(entity)
    with(ReactiveKSaveCommandDsl()) {
        block?.invoke(this)
        mode?.let { command = command.setMode(it) }
        associatedModeAll?.let { command = command.setAssociatedModeAll(it) }
        typeChangeAllowed?.let { command = command.setTypeChangeAllowed(it) }
        saveReturningEnabled?.let { command = command.setSaveReturningEnabled(it) }
        saveResultReadsAllProperties?.let { command = command.setSaveResultReadsAllProperties(it) }
        transactionRequired?.let { command = command.setTransactionRequired(it) }
        constraintViolationTranslatable?.let { command = command.setConstraintViolationTranslatable(it) }
    }
    return command
}

fun <E : Any> ReactiveEntities.saveEntitiesKCommand(
    entities: Iterable<E>,
    block: (ReactiveKSaveCommandDsl.() -> Unit)?,
): ReactiveBatchEntitySaveCommand<E> {
    var command = saveEntitiesCommand(entities)
    with(ReactiveKSaveCommandDsl()) {
        block?.invoke(this)
        mode?.let { command = command.setMode(it) }
        associatedModeAll?.let { command = command.setAssociatedModeAll(it) }
        typeChangeAllowed?.let { command = command.setTypeChangeAllowed(it) }
        saveReturningEnabled?.let { command = command.setSaveReturningEnabled(it) }
        saveResultReadsAllProperties?.let { command = command.setSaveResultReadsAllProperties(it) }
        transactionRequired?.let { command = command.setTransactionRequired(it) }
        constraintViolationTranslatable?.let { command = command.setConstraintViolationTranslatable(it) }
    }
    return command
}
