package io.github.flynndi.jimmer.reactive.kt.postgres

import io.github.flynndi.jimmer.reactive.ReactiveConnection
import io.github.flynndi.jimmer.reactive.ReactiveExecutor
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.kt.*
import io.github.flynndi.jimmer.reactive.kt.model.*
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection
import kotlinx.coroutines.runBlocking
import org.babyfish.jimmer.kt.isLoaded
import org.babyfish.jimmer.sql.kt.ast.expression.desc
import org.babyfish.jimmer.sql.kt.ast.expression.isNull
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class PostgresKotlinTreeFetchTest : KotlinPostgresTestSupport() {

    @Test
    fun recursiveFieldOrderOverridesTheDefaultForBothBatches() = runBlocking {
        execute("create temporary table tree_node(node_id bigint primary key, name text not null, parent_id bigint)")
        execute(
            """
            insert into pg_temp.tree_node values
                (1, 'Home', null), (9, 'Clothing', 1), (2, 'Food', 1),
                (18, 'Man', 9), (10, 'Woman', 9), (6, 'Bread', 2), (3, 'Drinks', 2), (4, 'Tea', 3)
            """
                .trimIndent()
        )
        val connections = mutableListOf<ReactiveConnection>()
        val statements = mutableListOf<String>()
        val bindings = mutableListOf<List<Any?>>()
        val client =
            ReactiveKSqlClient(
                ReactiveJSqlClient.newBuilder()
                    .setDialect(VertxPostgresDialect())
                    .setConnectionManager(VertxReactiveConnection.manager(pool))
                    .setExecutor { connection, sql, args ->
                        connections.add(connection)
                        statements.add(sql)
                        bindings.add(args)
                        ReactiveExecutor.DEFAULT.select(connection, sql, args)
                    }
                    .build()
            )

        val root =
            client
                .executeQuery(TreeNode::class) {
                    where(table.parentId.isNull())
                    select(
                        table.fetchBy {
                            name()
                            `childNodes*` {
                                batch(2)
                                depth(2)
                                filter { orderBy(table.id.desc()) }
                            }
                        }
                    )
                }
                .single()

        assertEquals(listOf(emptyList(), listOf(1L), listOf(9L, 2L)), bindings)
        statements.drop(1).forEach { assertTrue(it.endsWith("order by tb_1_.NODE_ID desc"), it) }
        connections.forEach { assertSame(connections.first(), it) }
        assertEquals("Home", root.name)
        assertEquals(listOf("Clothing", "Food"), root.childNodes.map { it.name })
        assertEquals(listOf("Man", "Woman"), root.childNodes[0].childNodes.map { it.name })
        assertEquals(listOf("Bread", "Drinks"), root.childNodes[1].childNodes.map { it.name })
        root.childNodes.flatMap { it.childNodes }.forEach { assertFalse(isLoaded(it, TreeNode::childNodes)) }
    }
}
