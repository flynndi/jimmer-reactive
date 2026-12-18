package io.github.flynndi.jimmer.reactive.quarkus.it.config

import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.kt.model.BookStore
import io.github.flynndi.jimmer.reactive.kt.model.TreeNode
import io.quarkus.arc.profile.IfBuildProfile
import jakarta.enterprise.inject.Produces
import jakarta.inject.Singleton
import jakarta.ws.rs.core.Application
import org.babyfish.jimmer.sql.runtime.EntityManager

// The fixture and the H2 example have different entities mapped to BOOK and BOOK_STORE.
internal fun testEntities() = EntityManager(Book::class.java, BookStore::class.java, TreeNode::class.java)

@Singleton
@IfBuildProfile("test")
class DatabaseTestApplication : Application() {
    // An empty set would scan the H2 resources during database tests.
    override fun getClasses(): Set<Class<*>> = setOf(DatabaseTestApplication::class.java)

    @Produces @Singleton fun entities() = testEntities()
}
