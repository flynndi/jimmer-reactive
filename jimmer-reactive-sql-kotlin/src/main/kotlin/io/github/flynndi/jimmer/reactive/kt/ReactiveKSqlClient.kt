package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import kotlinx.coroutines.future.await
import org.babyfish.jimmer.meta.ImmutableType
import org.babyfish.jimmer.sql.ast.Selection
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor
import kotlin.reflect.KClass

class ReactiveKSqlClient(javaClient: ReactiveJSqlClient) {

    private val client = javaClient as? ReactiveJSqlClientImplementor
        ?: throw IllegalArgumentException("The client must implement the Jimmer reactive query runtime")

    suspend fun <E : Any, R> executeQuery(
        entityType: KClass<E>,
        block: ReactiveKMutableRootQuery<E>.() -> Selection<R>
    ): List<R> = client.executeQuery(ImmutableType.get(entityType.java)) { query ->
        ReactiveKMutableRootQuery<E>(query).block()
    }.await()
}
