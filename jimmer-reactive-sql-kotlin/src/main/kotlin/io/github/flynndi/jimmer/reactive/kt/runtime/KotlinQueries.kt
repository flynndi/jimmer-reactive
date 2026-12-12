package io.github.flynndi.jimmer.reactive.kt.runtime

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.kt.ReactiveKMutableRootQuery
import org.babyfish.jimmer.meta.ImmutableType
import org.babyfish.jimmer.sql.ast.Selection
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor
import java.util.concurrent.CompletionStage
import kotlin.reflect.KClass

/** Shared query construction for Kotlin clients, independent of the async return type. */
fun <E : Any, R> ReactiveJSqlClient.executeKQuery(
    entityType: KClass<E>,
    block: ReactiveKMutableRootQuery<E>.() -> Selection<R>
): CompletionStage<List<R>> {
    require(this is ReactiveJSqlClientImplementor) { "The client must implement the Jimmer reactive query runtime" }
    return executeQuery(ImmutableType.get(entityType.java)) { ReactiveKMutableRootQuery<E>(it).block() }
}
