package io.github.flynndi.jimmer.reactive.kt

import org.babyfish.jimmer.kt.DslScope
import org.babyfish.jimmer.sql.ast.Selection
import org.babyfish.jimmer.sql.ast.query.MutableRootQuery
import org.babyfish.jimmer.sql.ast.query.specification.PredicateApplier
import org.babyfish.jimmer.sql.kt.KSubQueries
import org.babyfish.jimmer.sql.kt.ast.expression.KNonNullExpression
import org.babyfish.jimmer.sql.kt.ast.query.specification.KSpecificationArgs
import org.babyfish.jimmer.sql.kt.ast.table.KNonNullTable

@DslScope
class ReactiveKMutableRootQuery<E : Any> internal constructor(query: MutableRootQuery<*>) {

    // Jimmer creates its Kotlin table and converts Kotlin predicates through this public API.
    private val args = KSpecificationArgs<E>(PredicateApplier(query))

    val table: KNonNullTable<E> get() = args.table

    val subQueries: KSubQueries<KNonNullTable<E>> get() = args.subQueries

    fun where(vararg predicates: KNonNullExpression<Boolean>?) = args.where(*predicates)

    fun <R> select(selection: Selection<R>): Selection<R> = selection
}
