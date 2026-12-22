package io.github.flynndi.jimmer.reactive.spring

import io.github.flynndi.jimmer.reactive.ReactiveConfigurableRootQuery
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.ReactiveTypedRootQuery
import org.babyfish.jimmer.Page
import org.babyfish.jimmer.Slice
import org.babyfish.jimmer.sql.ast.query.LockMode
import org.babyfish.jimmer.sql.ast.query.LockWait
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono

/** Build the whole query, including both sides of a union, for each subscription. */
open class ReactorKTypedRootQuery<R>
internal constructor(
    private val client: ReactorJSqlClient,
    private val build: (ReactiveJSqlClient) -> ReactiveTypedRootQuery<R>,
) {

    fun execute(): Mono<List<R>> = client.execute { build(it).execute() }

    /** Consume within an active transaction. The driver may buffer the entire result. */
    fun stream(): Flux<R & Any> = client.stream { build(it).stream() }

    /**
     * Keep the transaction open while consuming rows. The driver may ignore [batchSize] or keep reading after cancellation. Use
     * a query limit to restrict the result size.
     *
     * @see ReactiveTypedRootQuery.stream
     */
    fun stream(batchSize: Int): Flux<R & Any> = client.stream { build(it).stream(batchSize) }

    fun fetchOne(): Mono<R & Any> = client.execute { build(it).fetchOne() }

    fun fetchOneOrNull(): Mono<R & Any> = client.execute { build(it).fetchOneOrNull() }

    fun fetchFirst(): Mono<R & Any> = client.execute { build(it).fetchFirst() }

    fun fetchFirstOrNull(): Mono<R & Any> = client.execute { build(it).fetchFirstOrNull() }

    infix fun union(other: ReactorKTypedRootQuery<R>): ReactorKTypedRootQuery<R> {
        require(client === other.client) { "Cannot combine queries from different SQL clients" }
        return ReactorKTypedRootQuery(client) { build(it).union(other.build(it)) }
    }

    infix fun unionAll(other: ReactorKTypedRootQuery<R>): ReactorKTypedRootQuery<R> {
        require(client === other.client) { "Cannot combine queries from different SQL clients" }
        return ReactorKTypedRootQuery(client) { build(it).unionAll(other.build(it)) }
    }
}

class ReactorKConfigurableRootQuery<R>
internal constructor(
    private val client: ReactorJSqlClient,
    private val build: (ReactiveJSqlClient) -> ReactiveConfigurableRootQuery<R>,
) : ReactorKTypedRootQuery<R>(client, build) {

    fun distinct() = ReactorKConfigurableRootQuery(client) { build(it).distinct() }

    fun limit(limit: Int) = ReactorKConfigurableRootQuery(client) { build(it).limit(limit) }

    fun limit(limit: Int, offset: Long) = ReactorKConfigurableRootQuery(client) { build(it).limit(limit, offset) }

    fun offset(offset: Long) = ReactorKConfigurableRootQuery(client) { build(it).offset(offset) }

    fun forUpdate(forUpdate: Boolean = true) = ReactorKConfigurableRootQuery(client) { build(it).forUpdate(forUpdate) }

    fun forUpdate(lockMode: LockMode, lockWait: LockWait) =
        ReactorKConfigurableRootQuery(client) { build(it).forUpdate(lockMode, lockWait) }

    fun setReverseSortOptimizationEnabled(enabled: Boolean) =
        ReactorKConfigurableRootQuery(client) { build(it).setReverseSortOptimizationEnabled(enabled) }

    fun exists(): Mono<Boolean> = client.execute { build(it).exists() }

    fun fetchUnlimitedCount(): Mono<Long> = client.execute { build(it).fetchUnlimitedCount() }

    fun fetchPage(pageIndex: Int, pageSize: Int): Mono<Page<R>> = client.execute { build(it).fetchPage(pageIndex, pageSize) }

    fun fetchSlice(limit: Int, offset: Int): Mono<Slice<R>> = client.execute { build(it).fetchSlice(limit, offset) }
}
