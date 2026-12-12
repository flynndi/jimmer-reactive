package io.github.flynndi.jimmer.reactive.kt.model

import org.babyfish.jimmer.sql.Entity
import org.babyfish.jimmer.sql.Id
import org.babyfish.jimmer.sql.ManyToMany

@Entity
interface ReadingList {
    @Id
    val id: Long

    @ManyToMany
    val books: List<Book>
}
