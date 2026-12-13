package io.github.flynndi.jimmer.reactive.kt.runtime

import io.github.flynndi.jimmer.reactive.ReactiveDeleteCommand
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.kt.ReactiveKDeleteCommandDsl
import io.github.flynndi.jimmer.reactive.kt.ReactiveKMutableDelete
import io.github.flynndi.jimmer.reactive.kt.ReactiveKMutableUpdate
import java.util.concurrent.CompletionStage
import kotlin.reflect.KClass
import org.babyfish.jimmer.meta.ImmutableType
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor

fun ReactiveDeleteCommand.configureKDelete(block: ReactiveKDeleteCommandDsl.() -> Unit): ReactiveDeleteCommand =
    ReactiveKDeleteCommandDsl(this).apply(block).command

fun <E : Any> ReactiveJSqlClient.executeKUpdate(
    entityType: KClass<E>,
    block: ReactiveKMutableUpdate<E>.() -> Unit,
): CompletionStage<Int> {
    require(this is ReactiveJSqlClientImplementor)
    return executeUpdate(ImmutableType.get(entityType.java)) { query, command ->
        ReactiveKMutableUpdate<E>(query, command).block()
    }
}

fun <E : Any> ReactiveJSqlClient.executeKDelete(
    entityType: KClass<E>,
    block: ReactiveKMutableDelete<E>.() -> Unit,
): CompletionStage<Int> {
    require(this is ReactiveJSqlClientImplementor)
    return executeDelete(ImmutableType.get(entityType.java)) { query, command ->
        ReactiveKMutableDelete<E>(query, command).block()
    }
}
