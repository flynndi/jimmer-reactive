package io.github.flynndi.jimmer.reactive.quarkus.example.entity

import io.github.flynndi.jimmer.reactive.quarkus.example.resolver.BookStoreAvgPriceResolver
import java.math.BigDecimal
import org.babyfish.jimmer.sql.Entity
import org.babyfish.jimmer.sql.Key
import org.babyfish.jimmer.sql.OneToMany
import org.babyfish.jimmer.sql.OrderedProp
import org.babyfish.jimmer.sql.Transient

@Entity
interface BookStore : BaseEntity {

    @Key val name: String

    val website: String?

    @Transient(BookStoreAvgPriceResolver::class) val avgPrice: BigDecimal

    @OneToMany(mappedBy = "store", orderedProps = [OrderedProp("name"), OrderedProp("edition", desc = true)])
    val books: List<Book>
}
