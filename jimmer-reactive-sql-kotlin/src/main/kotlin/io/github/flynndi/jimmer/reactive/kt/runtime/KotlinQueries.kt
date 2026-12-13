package io.github.flynndi.jimmer.reactive.kt.runtime

import io.github.flynndi.jimmer.reactive.ReactiveConfigurableRootQuery
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.kt.ReactiveKMutableRootQuery
import io.github.flynndi.jimmer.reactive.kt.ReactiveKQuerySelection
import kotlin.reflect.KClass
import org.babyfish.jimmer.meta.ImmutableType
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor

/** Shared by coroutine queries at construction time and Mutiny or Reactor queries at subscription time. */
fun <E : Any, R> ReactiveJSqlClient.createKQuery(
    entityType: KClass<E>,
    block: ReactiveKMutableRootQuery<E>.() -> ReactiveKQuerySelection<R>,
): ReactiveConfigurableRootQuery<R> {
    require(this is ReactiveJSqlClientImplementor) { "The client must implement the Jimmer reactive query runtime" }
    return createQuery(ImmutableType.get(entityType.java)) { query, root ->
        val selection = ReactiveKMutableRootQuery<E>(query, root).block()
        require(selection.owner === root) { "Select a projection from the current query" }
        selection.query
    }
}
