import org.gradle.api.Project
import org.gradle.api.artifacts.Configuration
import org.gradle.api.artifacts.MinimalExternalModuleDependency
import org.gradle.api.artifacts.VersionCatalogsExtension
import org.gradle.api.plugins.jvm.JvmTestSuite
import org.gradle.api.provider.Provider
import org.gradle.api.tasks.SourceSetContainer
import org.gradle.kotlin.dsl.*
import org.gradle.testing.base.TestingExtension

fun Project.databaseTest(
    database: String,
    driver: Provider<MinimalExternalModuleDependency>,
    driverTests: Boolean = false,
) {
    fun register(name: String, offline: Boolean) {
        val suite = testSuite(name, offline)
        suite.dependencies { implementation(driver) }
        checkDatabaseClasspath(configurations.getByName(suite.sources.runtimeClasspathConfigurationName), driver.get())
    }

    register("${database}Test", offline = false)
    // Exercise driver types without a server or a driver on the default test classpath.
    if (driverTests) register("${database}DriverTest", offline = true)
}

fun Project.testSuite(name: String, offline: Boolean = false): JvmTestSuite {
    val junit = extensions.getByType<VersionCatalogsExtension>().named("libs").findVersion("junit").get()
    val fixtures = pluginManager.hasPlugin("java-test-fixtures")
    val suite =
        extensions.getByType<TestingExtension>().suites.create<JvmTestSuite>(name) {
            useJUnitJupiter(junit.requiredVersion)
            dependencies {
                implementation(project())
                if (fixtures) implementation(testFixtures(project()))
            }
        }
    if (offline) {
        tasks.named("test") { dependsOn(suite) }
    } else {
        rootProject.tasks.named("integrationTest") { dependsOn(suite) }
        suite.targets.configureEach {
            testTask.configure {
                outputs.upToDateWhen { false }
                outputs.doNotCacheIf("Runs against a database") { true }
            }
        }
    }
    return suite
}

fun Project.checkDatabaseClasspath(config: Configuration, driver: MinimalExternalModuleDependency? = null) {
    val owner = path.removePrefix(":")
    rootProject.tasks.named<CheckDatabaseDependencies>("checkDatabaseDependencies") {
        classpath(owner, config, driver?.module?.name)
    }
}

// Keep the standard Quarkus test model and shared CDI beans for every profile.
fun Project.quarkusDatabaseTests(vararg databases: String) {
    val shared = extensions.getByType<SourceSetContainer>().getByName("test")
    for (database in databases) {
        val suite = testSuite("${database}Test")
        suite.dependencies { implementation(shared.output) }
        configurations["${database}TestImplementation"].extendsFrom(configurations["testImplementation"])
        configurations["${database}TestRuntimeOnly"].extendsFrom(configurations["testRuntimeOnly"])
    }
}
