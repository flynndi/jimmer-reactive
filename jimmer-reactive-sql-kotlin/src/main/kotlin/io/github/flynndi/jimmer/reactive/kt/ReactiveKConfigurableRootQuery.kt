package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveConfigurableRootQuery
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.ReactiveTypedRootQuery
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.future.await
import kotlinx.coroutines.jdk9.asFlow
import org.babyfish.jimmer.Page
import org.babyfish.jimmer.Slice
import org.babyfish.jimmer.sql.ast.query.LockMode
import org.babyfish.jimmer.sql.ast.query.LockWait

open class ReactiveKTypedRootQuery<R>
internal constructor(private val query: ReactiveTypedRootQuery<R>, protected val defaultBatchSize: Int) {

    suspend fun execute(): List<R> = query.execute().await()

    /** Consume within an active transaction. The driver may buffer the entire result. */
    fun stream(): Flow<R & Any> = stream(defaultBatchSize)

    /**
     * Keep the transaction open while consuming rows. The driver may ignore [batchSize] or keep reading after cancellation. Use
     * a query limit to restrict the result size. The coroutine buffer is bounded independently of driver prefetch.
     *
     * @see ReactiveTypedRootQuery.stream
     */
    fun stream(batchSize: Int): Flow<R & Any> =
        query.stream(batchSize).asFlow().buffer(batchSize.coerceAtMost(ReactiveJSqlClient.Builder.DEFAULT_BATCH_SIZE))

    suspend fun fetchOne(): R = query.fetchOne().await()

    suspend fun fetchOneOrNull(): R? = query.fetchOneOrNull().await()

    suspend fun fetchFirst(): R = query.fetchFirst().await()

    suspend fun fetchFirstOrNull(): R? = query.fetchFirstOrNull().await()

    infix fun union(other: ReactiveKTypedRootQuery<R>): ReactiveKTypedRootQuery<R> =
        ReactiveKTypedRootQuery(query.union(other.query), defaultBatchSize)

    infix fun unionAll(other: ReactiveKTypedRootQuery<R>): ReactiveKTypedRootQuery<R> =
        ReactiveKTypedRootQuery(query.unionAll(other.query), defaultBatchSize)
}

class ReactiveKConfigurableRootQuery<R>
internal constructor(private val query: ReactiveConfigurableRootQuery<R>, defaultBatchSize: Int) :
    ReactiveKTypedRootQuery<R>(query, defaultBatchSize) {

    private fun derive(next: ReactiveConfigurableRootQuery<R>) = ReactiveKConfigurableRootQuery(next, defaultBatchSize)

    fun distinct() = derive(query.distinct())

    fun limit(limit: Int) = derive(query.limit(limit))

    fun limit(limit: Int, offset: Long) = derive(query.limit(limit, offset))

    fun offset(offset: Long) = derive(query.offset(offset))

    fun forUpdate(forUpdate: Boolean = true) = derive(query.forUpdate(forUpdate))

    fun forUpdate(lockMode: LockMode, lockWait: LockWait) = derive(query.forUpdate(lockMode, lockWait))

    fun setReverseSortOptimizationEnabled(enabled: Boolean) = derive(query.setReverseSortOptimizationEnabled(enabled))

    suspend fun exists(): Boolean = query.exists().await()

    suspend fun fetchUnlimitedCount(): Long = query.fetchUnlimitedCount().await()

    suspend fun fetchPage(pageIndex: Int, pageSize: Int): Page<R> = query.fetchPage(pageIndex, pageSize).await()

    suspend fun fetchSlice(limit: Int, offset: Int): Slice<R> = query.fetchSlice(limit, offset).await()
}
