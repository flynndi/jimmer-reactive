package io.github.flynndi.jimmer.reactive.kt.model

import org.babyfish.jimmer.sql.Entity
import org.babyfish.jimmer.sql.Id

@Entity
interface Book {
    @Id
    val id: Long
    val name: String
    val subtitle: String?
}
