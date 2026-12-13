package io.github.flynndi.jimmer.reactive.kt

import org.babyfish.jimmer.kt.DslScope
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode
import org.babyfish.jimmer.sql.ast.mutation.SaveMode

/** One configuration block for single and batch commands. Unset options inherit the Java client's policy. */
@DslScope
class ReactiveKSaveCommandDsl internal constructor() : ReactiveKSaveCommandPartialDsl() {
    internal var mode: SaveMode? = null
        private set

    internal var associatedModeAll: AssociatedSaveMode? = null
        private set

    fun setMode(mode: SaveMode) {
        this.mode = mode
    }

    fun setAssociatedModeAll(mode: AssociatedSaveMode) {
        this.associatedModeAll = mode
    }
}

/** Explicit-mode overloads already have their save and association modes. */
@DslScope
sealed class ReactiveKSaveCommandPartialDsl {
    internal var typeChangeAllowed: Boolean? = null
        private set

    internal var saveReturningEnabled: Boolean? = null
        private set

    internal var saveResultReadsAllProperties: Boolean? = null
        private set

    internal var transactionRequired: Boolean? = null
        private set

    internal var constraintViolationTranslatable: Boolean? = null
        private set

    fun setTypeChangeAllowed(allowed: Boolean = true) {
        this.typeChangeAllowed = allowed
    }

    fun setSaveReturningEnabled(enabled: Boolean = true) {
        this.saveReturningEnabled = enabled
    }

    fun setSaveResultReadsAllProperties(readsAllProperties: Boolean = true) {
        this.saveResultReadsAllProperties = readsAllProperties
    }

    fun setTransactionRequired(required: Boolean) {
        this.transactionRequired = required
    }

    fun setConstraintViolationTranslatable(translatable: Boolean = true) {
        this.constraintViolationTranslatable = translatable
    }
}
