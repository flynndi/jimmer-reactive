package io.github.flynndi.jimmer.reactive.kt.runtime

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSaveCommandDsl

fun <E : Any> ReactiveJSqlClient.saveKCommand(
    entity: E,
    block: ReactiveKSaveCommandDsl<E>.() -> Unit
): ReactiveSimpleEntitySaveCommand<E> = ReactiveKSaveCommandDsl(saveCommand(entity)).apply(block).command
