package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.kt.model.Book
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.PrintStream
import java.nio.file.Path
import kotlin.io.path.writeText
import org.babyfish.jimmer.sql.Entity
import org.babyfish.jimmer.sql.kt.ast.table.KNonNullTable
import org.jetbrains.kotlin.cli.common.ExitCode
import org.jetbrains.kotlin.cli.jvm.K2JVMCompiler
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

class KotlinQueryCompilationTest {
    @TempDir lateinit var directory: Path

    @Test
    fun externalConsumerCannotCallInternalConstructors() {
        compile("io.github.flynndi.jimmer.reactive.kt.ReactiveKSaveCommandDsl()", "INVISIBLE_REFERENCE")
    }

    @Test
    fun nullableProjectionRequiresNullableElements() {
        val query = "client.executeQuery(Book::class) { select(table.subtitle) }"
        compile("val values: List<String?> = $query")
        compile("val values: List<String> = $query", "ARGUMENT_TYPE_MISMATCH")
    }

    @Test
    fun queryScopeHasNoSynchronousTerminalOrJdbcConnectionOverload() {
        compile(
            "client.executeQuery(Book::class) { select(table.subtitle) }",
            "ILLEGAL_SUSPEND_FUNCTION_CALL",
            suspendCaller = false,
        )
        compile(
            "client.executeQuery(Book::class) { select(table.subtitle).also { it.execute() } }",
            "UNRESOLVED_REFERENCE",
        )
        compile("client.executeQuery(Book::class, jdbc) { select(table.subtitle) }", "ARGUMENT_TYPE_MISMATCH")
    }

    @Test
    fun queryScopeCannotRunAnArbitrarySpecification() {
        compile("client.executeQuery(Book::class) { where(spec); select(table.subtitle) }", "NONE_APPLICABLE")
    }

    @Test
    fun businessCodeReusesKspTablesAndJimmerMutationResults() {
        compile(
            """
            val page: org.babyfish.jimmer.Page<Book> = client.createQuery(Book::class) {
                byName(null)
                select(table.fetchBy { name(); subtitle() })
            }.fetchPage(0, 20)
            val names: List<String?> = client.executeQuery(Book::class) { select(table.subtitle) }
            val saved = client.saveCommand(page.rows.first()) { setSaveReturningEnabled() }.execute()
            val affected: Int = saved.affectedRowCount(Book::class)
            """
                .trimIndent()
        )
        compile("client.createUpdate(Book::class) { set(table.name, null) }", "NONE_APPLICABLE")
    }

    private fun compile(statement: String, expectedError: String? = null, suspendCaller: Boolean = true) {
        val modifier = if (suspendCaller) "suspend " else ""
        val source =
            """
            import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
            import io.github.flynndi.jimmer.reactive.kt.model.*
            import org.babyfish.jimmer.sql.kt.ast.query.specification.KSpecification

            ${modifier}fun query(client: ReactiveKSqlClient, jdbc: java.sql.Connection, spec: KSpecification<Book>) {
                $statement
            }
        """
                .trimIndent()
        val file = directory.resolve("Consumer.kt").apply { writeText(source) }
        val classpath =
            listOf(
                    Book::class,
                    ReactiveKSqlClient::class,
                    ReactiveJSqlClient::class,
                    Entity::class,
                    KNonNullTable::class,
                    Unit::class,
                )
                .map { File(it.java.protectionDomain.codeSource.location.toURI()) }
                .distinct()
                .joinToString(File.pathSeparator)
        val output = ByteArrayOutputStream()
        val result =
            PrintStream(output).use {
                K2JVMCompiler()
                    .exec(
                        it,
                        "-no-stdlib",
                        "-no-reflect",
                        "-jvm-target",
                        "21",
                        "-Xrender-internal-diagnostic-names",
                        "-classpath",
                        classpath,
                        "-d",
                        directory.resolve("classes").toString(),
                        file.toString(),
                    )
            }
        val messages = output.toString(Charsets.UTF_8)
        if (expectedError == null) {
            assertEquals(ExitCode.OK, result, messages)
        } else {
            assertEquals(ExitCode.COMPILATION_ERROR, result, messages)
            val line = source.lines().indexOfFirst { it.trim() == statement } + 1
            assertTrue(
                messages.lineSequence().any {
                    "Consumer.kt:$line:" in it && "[$expectedError]" in it
                },
                messages,
            )
        }
    }
}
