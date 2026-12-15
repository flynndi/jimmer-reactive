package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.kt.model.*
import kotlinx.coroutines.runBlocking
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.kt.ast.expression.exists
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

class KotlinFieldFilterTest {

    @Test
    fun rejectsACorrelatedFieldPredicateBeforeSendingAssociationSql() {
        val db = QueryTestConnection()
        db.completeWith(1L)
        val failure =
            assertThrows<UnsupportedOperationException> {
                runBlocking {
                    db.client.executeQuery(TreeNode::class) {
                        select(
                            table.fetchBy {
                                childNodes({
                                    filter {
                                        where(
                                            exists(
                                                subQueries.forEntity(TreeNode::class) {
                                                    where(table.parentId eq parentTable.id, table.name eq "Tea")
                                                    select(table.id)
                                                }
                                            )
                                        )
                                    }
                                }) {
                                    name()
                                }
                            }
                        )
                    }
                }
            }
        assertEquals("Reactive field filters only support orderBy", failure.message)
        assertEquals("select tb_1_.NODE_ID from TREE_NODE tb_1_", db.sql)
    }

    @Test
    fun validatesAnUnloadedRecursiveFieldBeforeSendingRootSql() {
        val db = QueryTestConnection()
        db.completeWith(1L)
        val failure =
            assertThrows<UnsupportedOperationException> {
                runBlocking {
                    db.client.executeQuery(TreeNode::class) {
                        select(
                            table.fetchBy {
                                `childNodes*` {
                                    depth(0)
                                    filter { where(table.name eq "Tea") }
                                }
                            }
                        )
                    }
                }
            }
        assertEquals("Reactive field filters only support orderBy", failure.message)
        assertNull(db.sql)
    }
}
