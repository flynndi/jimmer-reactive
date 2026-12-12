package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveMutableDelete
import io.github.flynndi.jimmer.reactive.ReactiveMutableUpdate
import org.babyfish.jimmer.kt.DslScope
import org.babyfish.jimmer.sql.ast.Expression
import org.babyfish.jimmer.sql.ast.PropExpression
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode
import org.babyfish.jimmer.sql.ast.query.MutableRootQuery
import org.babyfish.jimmer.sql.kt.ast.expression.*
import org.babyfish.jimmer.sql.kt.ast.query.KFilterable
import org.babyfish.jimmer.sql.kt.ast.table.KNonNullTableEx

// Jimmer's ForEntityImpl wraps the metadata table in KNonNullTableExImpl.
@Suppress("UNCHECKED_CAST")
private fun <E : Any> filters(query: MutableRootQuery<*>) =
    KotlinQueryDsl.receiver<E>(query) as KFilterable<KNonNullTableEx<E>>

@DslScope
@Suppress("UNCHECKED_CAST")
class ReactiveKMutableUpdate<E : Any> internal constructor(
    query: MutableRootQuery<*>,
    private val update: ReactiveMutableUpdate<*>
) : KFilterable<KNonNullTableEx<E>> by filters<E>(query) {

    fun <X : Any> set(path: KNonNullPropExpression<X>, value: KNonNullExpression<X>) {
        update.set<X>(path as PropExpression<X>, value as Expression<X>)
    }

    fun <X : Any> set(path: KNonNullPropExpression<X>, value: X) {
        update.set<X>(path as PropExpression<X>, value)
    }

    fun <X : Any> set(path: KNullablePropExpression<X>, value: KExpression<X>) {
        update.set<X>(path as PropExpression<X>, value as Expression<X>)
    }

    fun <X : Any> set(path: KNullablePropExpression<X>, value: X?) {
        update.set<X>(path as PropExpression<X>, value)
    }
}

@DslScope
class ReactiveKMutableDelete<E : Any> internal constructor(
    query: MutableRootQuery<*>,
    private val delete: ReactiveMutableDelete<*>
) : KFilterable<KNonNullTableEx<E>> by filters<E>(query) {

    fun setMode(mode: DeleteMode) {
        delete.setMode(mode)
    }
}
