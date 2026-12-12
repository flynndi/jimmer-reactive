package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand
import org.babyfish.jimmer.kt.DslScope
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode
import org.babyfish.jimmer.sql.ast.mutation.SaveMode

/** Configure the immutable reactive command with the supported subset of Jimmer's KSaveCommandDsl. */
@DslScope
class ReactiveKSaveCommandDsl<E : Any> internal constructor(command: ReactiveSimpleEntitySaveCommand<E>) {
    internal var command = command
        private set

    fun setMode(mode: SaveMode) {
        command = command.setMode(mode)
    }

    fun setAssociatedModeAll(mode: AssociatedSaveMode) {
        command = command.setAssociatedModeAll(mode)
    }

    fun setTypeChangeAllowed(allowed: Boolean = true) {
        command = command.setTypeChangeAllowed(allowed)
    }

    fun setSaveReturningEnabled(enabled: Boolean = true) {
        command = command.setSaveReturningEnabled(enabled)
    }

    fun setSaveResultReadsAllProperties(readsAllProperties: Boolean = true) {
        command = command.setSaveResultReadsAllProperties(readsAllProperties)
    }
}
