package io.github.flynndi.jimmer.reactive.quarkus.it.transaction

import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.Book
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.UserRole
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.id
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.name
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.AbstractJimmerHttpTest
import io.github.flynndi.jimmer.reactive.quarkus.it.support.MixedBookWriter
import io.github.flynndi.jimmer.reactive.quarkus.uni
import io.quarkus.reactive.datasource.ReactiveDataSource
import io.quarkus.test.junit.QuarkusTest
import io.quarkus.test.junit.TestProfile
import io.quarkus.vertx.VertxContextSupport
import jakarta.inject.Inject
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

@QuarkusTest
@TestProfile(AbstractJimmerHttpTest.Example::class)
class H2TransactionTest {
    @Inject lateinit var writer: MixedBookWriter
    @Inject lateinit var books: ReactiveKSqlClient
    @Inject @ReactiveDataSource("roles") lateinit var roles: ReactiveKSqlClient

    @Test
    fun rejectsSwitchingDataSourcesAndRollsBackTheBookChange() {
        val failure =
            assertThrows(IllegalStateException::class.java) {
                VertxContextSupport.subscribeAndAwait<UserRole?> {
                    writer.write(books) {
                        val updated =
                            executeUpdate(Book::class) {
                                set(table.name, "uncommitted")
                                where(table.id eq 1L)
                            }
                        assertEquals(1, updated)
                        roles.findById(UserRole::class, 1L)
                    }
                }
            }
        assertTrue(failure.message.orEmpty().contains("Cannot use Jimmer data source 'roles'"), failure::toString)
        VertxContextSupport.subscribeAndAwait {
            books.uni {
                assertEquals("Learning GraphQL", findOneById(Book::class, 1L).name)
                assertEquals("admin", roles.findOneById(UserRole::class, 1L).roleId)
            }
        }
    }
}
