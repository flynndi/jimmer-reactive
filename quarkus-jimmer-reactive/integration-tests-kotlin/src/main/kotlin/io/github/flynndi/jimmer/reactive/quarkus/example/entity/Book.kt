package io.github.flynndi.jimmer.reactive.quarkus.example.entity

import java.math.BigDecimal
import org.babyfish.jimmer.sql.*

@Entity
interface Book : BaseEntity {

    @Key val name: String

    @Key val edition: Int

    val price: BigDecimal

    @ManyToOne val store: BookStore?

    @IdView val storeId: Long?

    @ManyToMany
    @JoinTable(name = "BOOK_AUTHOR_MAPPING", joinColumnName = "BOOK_ID", inverseJoinColumnName = "AUTHOR_ID")
    val authors: List<Author>

    @IdView("authors") val authorIds: List<Long>
}
