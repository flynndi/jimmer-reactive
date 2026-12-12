package io.github.flynndi.jimmer.reactive.kt.model

import org.babyfish.jimmer.sql.kt.ast.expression.asc
import org.babyfish.jimmer.sql.kt.ast.expression.`ilike?`
import org.babyfish.jimmer.sql.kt.ast.query.KMutableQuery
import org.babyfish.jimmer.sql.kt.ast.table.KNonNullTable

/** A business extension shared unchanged by coroutine and Mutiny clients. */
fun KMutableQuery<KNonNullTable<Book>>.byName(keyword: String?) {
    where(table.name `ilike?` keyword)
    orderBy(table.name.asc(), table.id.asc())
}
