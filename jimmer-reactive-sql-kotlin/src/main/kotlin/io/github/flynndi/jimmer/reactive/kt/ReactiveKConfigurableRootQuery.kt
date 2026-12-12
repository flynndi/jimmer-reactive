package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveConfigurableRootQuery
import io.github.flynndi.jimmer.reactive.ReactiveTypedRootQuery
import kotlinx.coroutines.future.await
import org.babyfish.jimmer.Page
import org.babyfish.jimmer.Slice
import org.babyfish.jimmer.sql.ast.query.LockMode
import org.babyfish.jimmer.sql.ast.query.LockWait

open class ReactiveKTypedRootQuery<R> internal constructor(
    private val query: ReactiveTypedRootQuery<R>
) {

    suspend fun execute(): List<R> = query.execute().await()

    suspend fun fetchOne(): R = query.fetchOne().await()

    suspend fun fetchOneOrNull(): R? = query.fetchOneOrNull().await()

    suspend fun fetchFirst(): R = query.fetchFirst().await()

    suspend fun fetchFirstOrNull(): R? = query.fetchFirstOrNull().await()

    infix fun union(other: ReactiveKTypedRootQuery<R>): ReactiveKTypedRootQuery<R> =
        ReactiveKTypedRootQuery(query.union(other.query))

    infix fun unionAll(other: ReactiveKTypedRootQuery<R>): ReactiveKTypedRootQuery<R> =
        ReactiveKTypedRootQuery(query.unionAll(other.query))
}

class ReactiveKConfigurableRootQuery<R> internal constructor(
    private val query: ReactiveConfigurableRootQuery<R>
) : ReactiveKTypedRootQuery<R>(query) {

    fun distinct() =
        ReactiveKConfigurableRootQuery(query.distinct())

    fun limit(limit: Int) =
        ReactiveKConfigurableRootQuery(query.limit(limit))

    fun limit(limit: Int, offset: Long) =
        ReactiveKConfigurableRootQuery(query.limit(limit, offset))

    fun offset(offset: Long) =
        ReactiveKConfigurableRootQuery(query.offset(offset))

    fun forUpdate(forUpdate: Boolean = true) =
        ReactiveKConfigurableRootQuery(query.forUpdate(forUpdate))

    fun forUpdate(lockMode: LockMode, lockWait: LockWait) =
        ReactiveKConfigurableRootQuery(query.forUpdate(lockMode, lockWait))

    fun setReverseSortOptimizationEnabled(enabled: Boolean) =
        ReactiveKConfigurableRootQuery(query.setReverseSortOptimizationEnabled(enabled))

    suspend fun exists(): Boolean = query.exists().await()

    suspend fun fetchUnlimitedCount(): Long = query.fetchUnlimitedCount().await()

    suspend fun fetchPage(pageIndex: Int, pageSize: Int): Page<R> =
        query.fetchPage(pageIndex, pageSize).await()

    suspend fun fetchSlice(limit: Int, offset: Int): Slice<R> =
        query.fetchSlice(limit, offset).await()
}
