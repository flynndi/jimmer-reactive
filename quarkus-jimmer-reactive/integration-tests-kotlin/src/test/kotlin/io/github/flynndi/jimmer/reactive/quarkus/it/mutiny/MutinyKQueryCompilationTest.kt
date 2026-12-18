package io.github.flynndi.jimmer.reactive.quarkus.it.mutiny

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.smallrye.mutiny.Uni
import java.io.File
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import kotlin.io.path.readText
import kotlin.io.path.writeText
import org.babyfish.jimmer.sql.Entity
import org.babyfish.jimmer.sql.kt.ast.table.KNonNullTable
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

class MutinyKQueryCompilationTest {
    @TempDir lateinit var directory: Path

    @Test
    fun coroutineAndUniClientsAcceptTheSameKotlinBusinessCode() {
        val body = "createQuery(Book::class) { byName(null); select(table.fetchBy { name() }) }.fetchPage(0, 20)"
        val projection = "executeQuery(Book::class) { select(table.subtitle) }"
        val save = "save(book) { setMode(SaveMode.UPSERT) }"
        val options =
            """
            sql.saveCommand(book, mode = SaveMode.UPDATE_ONLY) {
                setConstraintViolationTranslatable(translatable = false)
                setTransactionRequired(required = true)
            }
            sql.saveInputsCommand(input = emptyList<org.babyfish.jimmer.Input<Book>>(), block = null)
            """
                .trimIndent()
        val source =
            """
            import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
            import io.github.flynndi.jimmer.reactive.kt.model.*
            import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
            import io.smallrye.mutiny.Uni
            import org.babyfish.jimmer.Page
            import org.babyfish.jimmer.sql.ast.mutation.SaveMode

            suspend fun search(sql: ReactiveKSqlClient, book: Book) {
                val page: Page<Book> = sql.$body
                val values: List<String?> = sql.$projection
                val saved: Book = sql.$save.modifiedEntity
                val books: Map<Long?, Book> = sql.findMapByIds(Book::class, listOf(1L, null))
                $options
            }
            fun search(sql: MutinyKSqlClient, book: Book) {
                val page: Uni<Page<Book>> = sql.$body
                val values: Uni<List<String?>> = sql.$projection
                val saved: Uni<Book> = sql.$save.map { it.modifiedEntity }
                val books: Uni<Map<Long?, Book>> = sql.findMapByIds(Book::class, listOf(1L, null))
                $options
            }
        """
                .trimIndent()
        compile(source, 0)
        val negative =
            source
                .replace("Uni<List<String?>>", "Uni<List<String>>")
                .replace("setTransactionRequired(required = true)", "setMode(SaveMode.INSERT_ONLY)")
                .replace(
                    "setConstraintViolationTranslatable(translatable = false)",
                    "setAssociatedModeAll(org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND)",
                )
        val diagnostics = compile(negative, 1)
        negative.lines().forEachIndexed { index, code ->
            if (code.trimStart().startsWith("setMode(") || "setAssociatedModeAll" in code) {
                assertTrue(
                    diagnostics.lineSequence().any {
                        "Consumer.kt:${index + 1}:" in it && "UNRESOLVED_REFERENCE" in it
                    },
                    diagnostics,
                )
            }
        }
        val line = source.lines().indexOfFirst { "Uni<List<String?>>" in it } + 1
        assertTrue(
            diagnostics.lineSequence().any {
                "Consumer.kt:$line:" in it && "TYPE_MISMATCH" in it
            },
            diagnostics,
        )
    }

    private fun compile(source: String, expectedExit: Int): String {
        val file = directory.resolve("Consumer.kt").apply { writeText(source) }
        val output = directory.resolve("diagnostics.txt")
        val compiler = System.getProperty("jimmer.test.consumerCompiler")
        val stdlib = compiler.split(File.pathSeparator).filter { File(it).name.startsWith("kotlin-stdlib-") }
        val libraries =
            listOf(
                    Book::class,
                    ReactiveKSqlClient::class,
                    ReactiveJSqlClient::class,
                    MutinyKSqlClient::class,
                    Uni::class,
                    Entity::class,
                    KNonNullTable::class,
                )
                .map { File(it.java.protectionDomain.codeSource.location.toURI()).path }
        val result =
            ProcessBuilder(
                    File(System.getProperty("java.home"), "bin/java").path,
                    "-cp",
                    compiler,
                    "org.jetbrains.kotlin.cli.jvm.K2JVMCompiler",
                    "-no-stdlib",
                    "-no-reflect",
                    "-jvm-target",
                    "21",
                    "-Xrender-internal-diagnostic-names",
                    "-classpath",
                    (libraries + stdlib).joinToString(File.pathSeparator),
                    "-d",
                    directory.resolve("classes").toString(),
                    file.toString(),
                )
                .redirectErrorStream(true)
                .redirectOutput(output.toFile())
                .start()
        try {
            assertTrue(result.waitFor(60, TimeUnit.SECONDS))
            return output.readText().also { assertEquals(expectedExit, result.exitValue(), it) }
        } finally {
            result.destroyForcibly()
        }
    }
}
