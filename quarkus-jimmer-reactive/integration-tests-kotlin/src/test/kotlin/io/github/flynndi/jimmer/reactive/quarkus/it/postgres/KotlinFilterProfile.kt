package io.github.flynndi.jimmer.reactive.quarkus.it.postgres

import io.github.flynndi.jimmer.reactive.kt.model.*
import io.quarkus.reactive.datasource.ReactiveDataSource
import io.quarkus.test.junit.QuarkusTestProfile
import jakarta.enterprise.context.ApplicationScoped
import jakarta.enterprise.inject.Produces
import jakarta.inject.Singleton
import java.util.concurrent.atomic.AtomicInteger
import org.babyfish.jimmer.sql.ast.table.Table
import org.babyfish.jimmer.sql.filter.Filter
import org.babyfish.jimmer.sql.filter.FilterArgs
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.kt.ast.expression.exists
import org.babyfish.jimmer.sql.kt.filter.KFilter
import org.babyfish.jimmer.sql.kt.filter.KFilterArgs

class KotlinFilterProfile : QuarkusTestProfile {
    class Creations {
        val java = AtomicInteger()
        val kotlin = AtomicInteger()
    }

    @Produces @Singleton fun creations() = Creations()

    @Produces
    @ApplicationScoped
    @ReactiveDataSource("inventory")
    fun kotlinStores(creations: Creations): KFilter<BookStore> {
        creations.kotlin.incrementAndGet()
        return object : KFilter<BookStore> {
            override fun filter(args: KFilterArgs<BookStore>) {
                args.where(
                    exists(
                        args.wildSubQueries.forEntity(Book::class) {
                            where(table.storeId eq parentTable.id, table.name eq "Jimmer")
                        }
                    )
                )
            }
        }
    }

    @Produces
    @ReactiveDataSource("inventory")
    fun javaStores(creations: Creations): Filter<Table<BookStore>> {
        creations.java.incrementAndGet()
        return object : Filter<Table<BookStore>> {
            override fun filter(args: FilterArgs<Table<BookStore>>) {
                args.where(args.table.get<Long>("id").eq(10L))
            }
        }
    }
}
