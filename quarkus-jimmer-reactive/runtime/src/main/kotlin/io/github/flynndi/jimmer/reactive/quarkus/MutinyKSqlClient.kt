package io.github.flynndi.jimmer.reactive.quarkus

import io.github.flynndi.jimmer.reactive.ReactiveConnection
import io.github.flynndi.jimmer.reactive.kt.ReactiveKMutableRootQuery
import io.github.flynndi.jimmer.reactive.kt.runtime.executeKQuery
import io.smallrye.mutiny.Uni
import org.babyfish.jimmer.sql.ast.Selection
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult
import org.babyfish.jimmer.sql.fetcher.Fetcher
import kotlin.reflect.KClass

/** Kotlin DSL over the same data source and transaction as the injected Java client. */
class MutinyKSqlClient(private val client: MutinyJSqlClient) {

    fun <E : Any, R> executeQuery(
        entityType: KClass<E>,
        block: ReactiveKMutableRootQuery<E>.() -> Selection<R>
    ): Uni<List<R>> = client.execute { it.executeKQuery(entityType, block) }

    fun <E : Any> findById(type: KClass<E>, id: Any): Uni<E?> =
        client.findById(type.java, id)

    fun <E : Any> findById(fetcher: Fetcher<E>, id: Any): Uni<E?> =
        client.findById(fetcher, id)

    fun <E : Any> save(entity: E): Uni<SimpleSaveResult<E>> = client.save(entity)

    fun <R> withConnection(
        connection: ReactiveConnection,
        block: (MutinyKSqlClient) -> Uni<R>
    ): Uni<R> = client.withConnection(connection) { block(MutinyKSqlClient(it)) }
}
