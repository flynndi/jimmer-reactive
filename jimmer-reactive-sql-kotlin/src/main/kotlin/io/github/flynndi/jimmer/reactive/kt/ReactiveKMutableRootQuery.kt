package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveConfigurableRootQuery
import io.github.flynndi.jimmer.reactive.ReactiveMutableRootQuery
import org.babyfish.jimmer.kt.DslScope
import org.babyfish.jimmer.sql.ast.Selection
import org.babyfish.jimmer.sql.ast.query.LockMode
import org.babyfish.jimmer.sql.ast.query.LockWait
import org.babyfish.jimmer.sql.ast.query.MutableRootQuery
import org.babyfish.jimmer.sql.kt.ast.query.KMutableQuery
import org.babyfish.jimmer.sql.kt.ast.table.KNonNullTable
import org.babyfish.jimmer.sql.runtime.TupleMapper

@DslScope
class ReactiveKMutableRootQuery<E : Any>
internal constructor(
    query: MutableRootQuery<*>,
    private val root: ReactiveMutableRootQuery<*>,
) : KMutableQuery<KNonNullTable<E>> by KotlinQueryDsl.receiver<E>(query) {

    fun selectCount() = ReactiveKQuerySelection(root, root.selectCount())

    fun <R> select(selection: Selection<R>) = ReactiveKQuerySelection(root, root.select(selection))

    fun <R> select(mapper: TupleMapper<R>) = ReactiveKQuerySelection(root, root.select(mapper))

    fun <T1, T2> select(
        selection1: Selection<T1>,
        selection2: Selection<T2>,
    ) = ReactiveKQuerySelection(root, root.select(selection1, selection2))

    fun <T1, T2, T3> select(
        selection1: Selection<T1>,
        selection2: Selection<T2>,
        selection3: Selection<T3>,
    ) = ReactiveKQuerySelection(root, root.select(selection1, selection2, selection3))

    fun <T1, T2, T3, T4> select(
        selection1: Selection<T1>,
        selection2: Selection<T2>,
        selection3: Selection<T3>,
        selection4: Selection<T4>,
    ) = ReactiveKQuerySelection(root, root.select(selection1, selection2, selection3, selection4))

    fun <T1, T2, T3, T4, T5> select(
        selection1: Selection<T1>,
        selection2: Selection<T2>,
        selection3: Selection<T3>,
        selection4: Selection<T4>,
        selection5: Selection<T5>,
    ) =
        ReactiveKQuerySelection(
            root,
            root.select(selection1, selection2, selection3, selection4, selection5),
        )

    fun <T1, T2, T3, T4, T5, T6> select(
        selection1: Selection<T1>,
        selection2: Selection<T2>,
        selection3: Selection<T3>,
        selection4: Selection<T4>,
        selection5: Selection<T5>,
        selection6: Selection<T6>,
    ) =
        ReactiveKQuerySelection(
            root,
            root.select(selection1, selection2, selection3, selection4, selection5, selection6),
        )

    fun <T1, T2, T3, T4, T5, T6, T7> select(
        selection1: Selection<T1>,
        selection2: Selection<T2>,
        selection3: Selection<T3>,
        selection4: Selection<T4>,
        selection5: Selection<T5>,
        selection6: Selection<T6>,
        selection7: Selection<T7>,
    ) =
        ReactiveKQuerySelection(
            root,
            root.select(selection1, selection2, selection3, selection4, selection5, selection6, selection7),
        )

    fun <T1, T2, T3, T4, T5, T6, T7, T8> select(
        selection1: Selection<T1>,
        selection2: Selection<T2>,
        selection3: Selection<T3>,
        selection4: Selection<T4>,
        selection5: Selection<T5>,
        selection6: Selection<T6>,
        selection7: Selection<T7>,
        selection8: Selection<T8>,
    ) =
        ReactiveKQuerySelection(
            root,
            root.select(selection1, selection2, selection3, selection4, selection5, selection6, selection7, selection8),
        )

    fun <T1, T2, T3, T4, T5, T6, T7, T8, T9> select(
        selection1: Selection<T1>,
        selection2: Selection<T2>,
        selection3: Selection<T3>,
        selection4: Selection<T4>,
        selection5: Selection<T5>,
        selection6: Selection<T6>,
        selection7: Selection<T7>,
        selection8: Selection<T8>,
        selection9: Selection<T9>,
    ) =
        ReactiveKQuerySelection(
            root,
            root.select(
                selection1,
                selection2,
                selection3,
                selection4,
                selection5,
                selection6,
                selection7,
                selection8,
                selection9,
            ),
        )
}

/** The projection can be configured in the DSL, but only the enclosing client can execute it. */
class ReactiveKQuerySelection<R>
internal constructor(
    internal val owner: ReactiveMutableRootQuery<*>,
    internal val query: ReactiveConfigurableRootQuery<R>,
) {
    fun distinct() = ReactiveKQuerySelection(owner, query.distinct())

    fun limit(limit: Int) = ReactiveKQuerySelection(owner, query.limit(limit))

    fun limit(limit: Int, offset: Long) = ReactiveKQuerySelection(owner, query.limit(limit, offset))

    fun offset(offset: Long) = ReactiveKQuerySelection(owner, query.offset(offset))

    fun forUpdate(forUpdate: Boolean = true) = ReactiveKQuerySelection(owner, query.forUpdate(forUpdate))

    fun forUpdate(lockMode: LockMode, lockWait: LockWait) = ReactiveKQuerySelection(owner, query.forUpdate(lockMode, lockWait))

    fun setReverseSortOptimizationEnabled(enabled: Boolean) =
        ReactiveKQuerySelection(owner, query.setReverseSortOptimizationEnabled(enabled))
}
