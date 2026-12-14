package io.github.flynndi.jimmer.reactive.spring

import io.github.flynndi.jimmer.reactive.kt.model.*
import io.github.flynndi.jimmer.reactive.kt.model.dto.BookInput
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct
import io.github.flynndi.jimmer.reactive.spring.SpringPostgresTestSupport.await
import io.github.flynndi.jimmer.reactive.testing.KotlinBookTable
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases
import io.r2dbc.spi.ConnectionFactories
import org.babyfish.jimmer.sql.ast.mutation.SaveMode
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.runtime.EntityManager
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.springframework.r2dbc.connection.R2dbcTransactionManager
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.transaction.reactive.TransactionalOperator
import reactor.core.publisher.Mono

internal abstract class ReactorKDatabaseTest(private val uri: String, private val product: DatabaseProduct) {

    @Test
    fun readsKspInputByGeneratedIdBeforeRollback() {
        val factory = ConnectionFactories.get("r2dbc:$uri")
        val books = KotlinBookTable(product, Book::class.java)
        SpringContextTestSupport.context(
                factory,
                { ctx ->
                    ctx.beanFactory.registerSingleton("entities", EntityManager(Book::class.java, BookStore::class.java))
                    ctx.beanFactory.registerSingleton("naming", books)
                },
                "language",
                "kotlin",
                "mutation-transaction-required",
                "true",
            )
            .use { context ->
                val sql = context.getBean(ReactorKSqlClient::class.java)
                val tx = TransactionalOperator.create(R2dbcTransactionManager(factory))
                val db = DatabaseClient.create(factory)
                // One connection must stay open to keep an in-memory H2 database alive across transactions.
                val keeper = if (product == DatabaseProduct.H2) await(Mono.from(factory.create())) else null
                try {
                    await(db.sql(books.createSql()).then())
                    try {
                        val read =
                            tx.execute { status ->
                                    status.setRollbackOnly()
                                    sql.save(BookInput("Kotlin"), SaveMode.INSERT_ONLY).flatMap { saved ->
                                        sql.executeQuery(Book::class) {
                                            where(table.id eq saved.modifiedEntity.id)
                                            select(table.name)
                                        }
                                    }
                                }
                                .single()
                        assertEquals(listOf("Kotlin"), await(read))
                        assertFalse(await(db.sql(books.selectSql()).fetch().all().hasElements()))
                    } finally {
                        await(db.sql(books.dropSql()).then())
                    }
                } finally {
                    if (keeper != null) await(Mono.from(keeper.close()))
                }
            }
    }
}

@Tag("postgres")
internal class PostgresKotlinDatabaseTest : ReactorKDatabaseTest(NativeDatabases.POSTGRES, DatabaseProduct.POSTGRESQL)

@Tag("h2") internal class H2KotlinDatabaseTest : ReactorKDatabaseTest(NativeDatabases.h2(), DatabaseProduct.H2)

@Tag("mysql") internal class MySqlKotlinDatabaseTest : ReactorKDatabaseTest(NativeDatabases.MYSQL, DatabaseProduct.MYSQL)

@Tag("mariadb")
internal class MariaDbKotlinDatabaseTest : ReactorKDatabaseTest(NativeDatabases.MARIADB, DatabaseProduct.MARIADB)

@Tag("sqlserver")
internal class SqlServerKotlinDatabaseTest : ReactorKDatabaseTest(NativeDatabases.SQL_SERVER, DatabaseProduct.SQL_SERVER)

@Tag("oracle")
internal class OracleKotlinDatabaseTest : ReactorKDatabaseTest(NativeDatabases.ORACLE_R2DBC, DatabaseProduct.ORACLE)
