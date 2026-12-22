package io.github.flynndi.jimmer.reactive.quarkus

import io.github.flynndi.jimmer.reactive.ReactiveConfigurableRootQuery
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.ReactiveTypedRootQuery
import io.smallrye.mutiny.Multi
import io.smallrye.mutiny.Uni
import org.babyfish.jimmer.Page
import org.babyfish.jimmer.Slice
import org.babyfish.jimmer.sql.ast.query.LockMode
import org.babyfish.jimmer.sql.ast.query.LockWait

/** Build the whole query, including both sides of a union, for each subscription. */
open class MutinyKTypedRootQuery<R>
internal constructor(
    private val client: MutinyJSqlClient,
    private val build: (ReactiveJSqlClient) -> ReactiveTypedRootQuery<R>,
) {

    fun execute(): Uni<List<R>> = client.execute { build(it).execute() }

    /**
     * Consume within an active transaction. The driver may buffer the entire result. The H2 JDBC bridge does not support
     * streaming.
     */
    fun stream(): Multi<R & Any> = client.stream { build(it).stream() }

    /**
     * Keep the transaction open while consuming rows. The driver may ignore [batchSize] or keep reading after cancellation. Use
     * a query limit to restrict the result size. For H2 over Vert.x JDBC, use [execute] or pagination.
     *
     * @see ReactiveTypedRootQuery.stream
     */
    fun stream(batchSize: Int): Multi<R & Any> = client.stream { build(it).stream(batchSize) }

    fun fetchOne(): Uni<R> = client.execute { build(it).fetchOne() }

    fun fetchOneOrNull(): Uni<R?> = client.execute { build(it).fetchOneOrNull() }

    fun fetchFirst(): Uni<R> = client.execute { build(it).fetchFirst() }

    fun fetchFirstOrNull(): Uni<R?> = client.execute { build(it).fetchFirstOrNull() }

    infix fun union(other: MutinyKTypedRootQuery<R>): MutinyKTypedRootQuery<R> {
        require(client === other.client) { "Cannot combine queries from different SQL clients" }
        return MutinyKTypedRootQuery(client) { build(it).union(other.build(it)) }
    }

    infix fun unionAll(other: MutinyKTypedRootQuery<R>): MutinyKTypedRootQuery<R> {
        require(client === other.client) { "Cannot combine queries from different SQL clients" }
        return MutinyKTypedRootQuery(client) { build(it).unionAll(other.build(it)) }
    }
}

class MutinyKConfigurableRootQuery<R>
internal constructor(
    private val client: MutinyJSqlClient,
    private val build: (ReactiveJSqlClient) -> ReactiveConfigurableRootQuery<R>,
) : MutinyKTypedRootQuery<R>(client, build) {

    fun distinct() = MutinyKConfigurableRootQuery(client) { build(it).distinct() }

    fun limit(limit: Int) = MutinyKConfigurableRootQuery(client) { build(it).limit(limit) }

    fun limit(limit: Int, offset: Long) = MutinyKConfigurableRootQuery(client) { build(it).limit(limit, offset) }

    fun offset(offset: Long) = MutinyKConfigurableRootQuery(client) { build(it).offset(offset) }

    fun forUpdate(forUpdate: Boolean = true) = MutinyKConfigurableRootQuery(client) { build(it).forUpdate(forUpdate) }

    fun forUpdate(lockMode: LockMode, lockWait: LockWait) =
        MutinyKConfigurableRootQuery(client) { build(it).forUpdate(lockMode, lockWait) }

    fun setReverseSortOptimizationEnabled(enabled: Boolean) =
        MutinyKConfigurableRootQuery(client) { build(it).setReverseSortOptimizationEnabled(enabled) }

    fun exists(): Uni<Boolean> = client.execute { build(it).exists() }

    fun fetchUnlimitedCount(): Uni<Long> = client.execute { build(it).fetchUnlimitedCount() }

    fun fetchPage(pageIndex: Int, pageSize: Int): Uni<Page<R>> = client.execute { build(it).fetchPage(pageIndex, pageSize) }

    fun fetchSlice(limit: Int, offset: Int): Uni<Slice<R>> = client.execute { build(it).fetchSlice(limit, offset) }
}
