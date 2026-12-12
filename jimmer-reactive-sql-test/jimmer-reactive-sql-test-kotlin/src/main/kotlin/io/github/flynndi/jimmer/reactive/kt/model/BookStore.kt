package io.github.flynndi.jimmer.reactive.kt.model

import org.babyfish.jimmer.sql.Entity
import org.babyfish.jimmer.sql.Id
import org.babyfish.jimmer.sql.OneToMany
import org.babyfish.jimmer.sql.Transient

@Entity
interface BookStore {
    @Id
    val id: Long

    @Transient(ref = "displayName")
    val displayName: String?

    @OneToMany(mappedBy = "store")
    val books: List<Book>
}
