import org.gradle.api.artifacts.component.ModuleComponentIdentifier
import org.gradle.api.artifacts.component.ProjectComponentIdentifier
import java.util.zip.ZipFile

plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.ksp)
}

dependencies {
    implementation(project(":jimmer-reactive-sql"))
    implementation(libs.jimmer.sql.kotlin) {
        exclude(group = "org.babyfish.jimmer", module = "jimmer-sql")
    }
    ksp(libs.jimmer.ksp)
    compileOnly(libs.jackson2.databind) // KSP Input builder annotations

    testImplementation(project(":jimmer-reactive-sql-kotlin"))
    testImplementation(project(":jimmer-reactive-vertx"))
    testImplementation(libs.vertx.pg.client)
    testImplementation(libs.kotlin.compiler.embeddable)
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
}

val verifySqlClasspaths = tasks.register("verifySqlClasspaths") {
    group = "verification"
    description = "Verify that the Kotlin consumer uses the reactive SQL implementation on every classpath."

    val expectedSqlProjectPath = project(":jimmer-reactive-sql").buildTreePath
    for (name in listOf("compileClasspath", "runtimeClasspath", "testCompileClasspath", "testRuntimeClasspath")) {
        val artifacts = configurations[name].incoming.artifacts
        val resolved = artifacts.resolvedArtifacts
        inputs.files(artifacts.artifactFiles).withPropertyName(name)
        doLast {
            val dependencies = resolved.get()
            val jdbcSql = dependencies.map { it.id.componentIdentifier }.filterIsInstance<ModuleComponentIdentifier>()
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
    val postgres = providers.environmentVariable("JIMMER_TEST_PG_URI").map { it.isNotBlank() }.orElse(false)
    inputs.property("postgresConfigured", postgres)
    systemProperty("jimmer.test.requirePostgres", providers.gradleProperty("requirePostgres").isPresent)
    outputs.upToDateWhen { !postgres.get() }
}
