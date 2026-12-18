package io.github.flynndi.jimmer.reactive.spring.example.resolver

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver
import io.github.flynndi.jimmer.reactive.kt.runtime.createKQuery
import io.github.flynndi.jimmer.reactive.spring.example.entity.Book
import io.github.flynndi.jimmer.reactive.spring.example.entity.price
import io.github.flynndi.jimmer.reactive.spring.example.entity.storeId
import java.math.BigDecimal
import java.util.concurrent.CompletionStage
import org.babyfish.jimmer.sql.kt.ast.expression.asNonNull
import org.babyfish.jimmer.sql.kt.ast.expression.avgAsDecimal
import org.babyfish.jimmer.sql.kt.ast.expression.valueIn
import org.springframework.stereotype.Component

@Component
class BookStoreAvgPriceResolver : ReactiveTransientResolver<Long, BigDecimal> {
    override fun resolve(ids: Collection<Long>, client: ReactiveJSqlClient): CompletionStage<Map<Long, BigDecimal>> =
        client
            .createKQuery(Book::class) {
                val storeId = table.storeId.asNonNull()
                where(storeId valueIn ids)
                groupBy(storeId)
                select(storeId, avgAsDecimal(table.price))
            }
            .execute()
            .thenApply { rows -> rows.associate { (id, avgPrice) -> id to (avgPrice ?: BigDecimal.ZERO) } }

    override fun getDefaultValue(): BigDecimal = BigDecimal.ZERO
}
