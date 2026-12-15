import com.google.devtools.ksp.gradle.KspAATask
import java.util.zip.ZipFile
import org.gradle.api.artifacts.component.ModuleComponentIdentifier
import org.gradle.api.artifacts.component.ProjectComponentIdentifier

plugins {
    `java-library`
    `java-test-fixtures`
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.ksp)
}

databaseTest("postgres", libs.vertx.pg.client)

checkDatabaseClasspath(configurations.testRuntimeClasspath.get())

dependencies {
    api(project(":jimmer-reactive-sql"))
    api(libs.jimmer.sql.kotlin) {
        exclude(group = "org.babyfish.jimmer", module = "jimmer-sql")
    }
    api(libs.kotlinx.coroutines.core)

    kspTestFixtures(libs.jimmer.ksp)
    kspTestFixtures(files("src/testFixtures/dto"))
    testFixturesCompileOnly(libs.jackson2.databind)

    kspTest(libs.jimmer.ksp)
    "postgresTestImplementation"(project(":jimmer-reactive-vertx"))
    testImplementation(libs.kotlin.compiler.embeddable)
    "postgresTestImplementation"(testFixtures(project(":jimmer-reactive-sql")))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
}

// Jimmer KSP merges the previous test entity index into testFixtures on incremental builds.
// Only the shared models need an index for application discovery.
tasks.withType<KspAATask>().configureEach {
    if (name == "kspTestKotlin") {
        kspConfig.processorOptions.put("jimmer.buddy.ignoreResourceGeneration", "true")
    }
}

val verifySqlClasspaths =
    tasks.register("verifySqlClasspaths") {
        group = "verification"
        description = "Verify that the Kotlin consumer uses the reactive SQL implementation on every classpath."

        val expectedSqlProjectPath = project(":jimmer-reactive-sql").buildTreePath
        val classpaths =
            listOf(
                "compileClasspath",
                "runtimeClasspath",
                "testFixturesCompileClasspath",
                "testFixturesRuntimeClasspath",
                "testCompileClasspath",
                "testRuntimeClasspath",
                "postgresTestCompileClasspath",
                "postgresTestRuntimeClasspath",
            )
        for (name in classpaths) {
            val artifacts = configurations[name].incoming.artifacts
            val resolved = artifacts.resolvedArtifacts
            inputs.files(artifacts.artifactFiles).withPropertyName(name)
            doLast {
                val dependencies = resolved.get()
                val jdbcSql =
                    dependencies
                        .map { it.id.componentIdentifier }
                        .filterIsInstance<ModuleComponentIdentifier>()
                        .filter { it.group == "org.babyfish.jimmer" && it.module == "jimmer-sql" }
                check(jdbcSql.isEmpty()) { "$name contains upstream JDBC SQL: $jdbcSql" }

                val classFile = "org/babyfish/jimmer/sql/ast/table/spi/AbstractTypedTable.class"
                val providers = dependencies.filter { artifact ->
                    val file = artifact.file
                    if (file.isDirectory) file.resolve(classFile).isFile
                    else file.extension == "jar" && ZipFile(file).use { it.getEntry(classFile) != null }
                }
                val owner = providers.singleOrNull()?.id?.componentIdentifier as? ProjectComponentIdentifier
                check(owner?.buildTreePath == expectedSqlProjectPath) {
                    "$name must obtain $classFile only from $expectedSqlProjectPath, found ${providers.map { it.file }}"
                }
            }
        }
    }

tasks.test {
    dependsOn(verifySqlClasspaths)
}
