package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveDeleteCommand
import org.babyfish.jimmer.kt.DslScope
import org.babyfish.jimmer.kt.toImmutableProp
import org.babyfish.jimmer.sql.DissociateAction
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode
import kotlin.reflect.KProperty1

/** The subset of Jimmer's KDeleteCommandDsl supported by reactive ID deletion. */
@DslScope
class ReactiveKDeleteCommandDsl internal constructor(internal var command: ReactiveDeleteCommand) {

    fun setMode(mode: DeleteMode) {
        command = command.setMode(mode)
    }

    fun setDissociateAction(prop: KProperty1<*, *>, action: DissociateAction) {
        command = command.setDissociateAction(prop.toImmutableProp(), action)
    }

    fun setTransactionRequired(required: Boolean) {
        command = command.setTransactionRequired(required)
    }
}
