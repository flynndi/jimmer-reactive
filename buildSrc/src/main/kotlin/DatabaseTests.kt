import org.gradle.api.Project
import org.gradle.api.artifacts.Configuration
import org.gradle.api.artifacts.MinimalExternalModuleDependency
import org.gradle.api.attributes.Usage
import org.gradle.api.provider.Provider
import org.gradle.api.tasks.SourceSetContainer
import org.gradle.api.tasks.testing.Test
import org.gradle.kotlin.dsl.*

// Compile all tests together. Add the selected driver only to the JVM running its package.
fun Project.databaseTest(
    database: String,
    driver: Provider<MinimalExternalModuleDependency>,
    driverTests: Boolean = false,
) {
    fun register(name: String, offline: Boolean) {
        val runtime = isolatedTest(name, driver, offline)
        checkDatabaseClasspath(runtime, driver.get())
    }

    register("${database}Test", offline = false)
    if (driverTests) register("${database}DriverTest", offline = true)
}

fun Project.isolatedTest(name: String, dependency: Provider<MinimalExternalModuleDependency>, offline: Boolean): Configuration {
    dependencies.add("testCompileOnly", dependency)
    val runtime =
        configurations.create("${name}RuntimeClasspath") {
            isCanBeConsumed = false
            extendsFrom(configurations["testImplementation"], configurations["testRuntimeOnly"])
            attributes { attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage.JAVA_RUNTIME)) }
        }
    dependencies.add(runtime.name, dependency)
    registerPackageTest(name, offline, runtime)
    return runtime
}

// Quarkus augments one shared test application. @TestProfile selects the pools.
fun Project.quarkusDatabaseTests(vararg databases: String) {
    for (database in databases) registerPackageTest("${database}Test")
}

private fun Project.registerPackageTest(name: String, offline: Boolean = false, runtime: Configuration? = null) {
    val pattern = "**/${name.removeSuffix("Test").lowercase()}/**"
    val test = extensions.getByType<SourceSetContainer>()["test"]
    // Preserve the module outputs, including any test fixtures, when replacing runtime dependencies.
    val classpath =
        if (runtime == null) test.runtimeClasspath else test.runtimeClasspath - configurations["testRuntimeClasspath"] + runtime
    val run =
        tasks.register<Test>(name) {
            group = "verification"
            testClassesDirs = test.output.classesDirs
            this.classpath = classpath
            include(pattern)
            if (!offline) {
                outputs.upToDateWhen { false }
                outputs.doNotCacheIf("Runs against a database") { true }
            }
        }
    tasks.named<Test>("test") {
        // Kotlin emits module metadata even when every test class belongs to an integration package.
        exclude(pattern, "META-INF/**")
        if (offline) dependsOn(run)
    }
    if (!offline) rootProject.tasks.named("integrationTest") { dependsOn(run) }
}

fun Project.checkDatabaseClasspath(config: Configuration, driver: MinimalExternalModuleDependency? = null) {
    val owner = path.removePrefix(":")
    rootProject.tasks.named<CheckDatabaseDependencies>("checkDatabaseDependencies") {
        classpath(owner, config, driver?.module?.name)
    }
}
