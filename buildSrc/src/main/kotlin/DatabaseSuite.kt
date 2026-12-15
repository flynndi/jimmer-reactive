import org.gradle.api.Project
import org.gradle.api.artifacts.Configuration
import org.gradle.api.artifacts.MinimalExternalModuleDependency
import org.gradle.api.artifacts.VersionCatalogsExtension
import org.gradle.api.plugins.jvm.JvmTestSuite
import org.gradle.api.provider.Provider
import org.gradle.kotlin.dsl.*
import org.gradle.testing.base.TestingExtension

fun Project.databaseTest(
    database: String,
    driver: Provider<MinimalExternalModuleDependency>,
    driverTests: Boolean = false,
) {
    val junit = extensions.getByType<VersionCatalogsExtension>().named("libs").findVersion("junit").get()
    val suites = extensions.getByType<TestingExtension>().suites

    fun suite(name: String): JvmTestSuite {
        val suite =
            suites.create<JvmTestSuite>(name) {
                useJUnitJupiter(junit.requiredVersion)
                dependencies {
                    implementation(project())
                    implementation(testFixtures(project()))
                    implementation(driver)
                }
            }
        checkDatabaseClasspath(configurations.getByName(suite.sources.runtimeClasspathConfigurationName), driver.get())
        return suite
    }

    suite("${database}Test").targets.configureEach {
        testTask.configure {
            outputs.upToDateWhen { false }
            outputs.doNotCacheIf("Runs against a database") { true }
        }
    }
    // Exercise driver-specific types offline without putting a driver on the default test classpath.
    if (driverTests) {
        val offline = suite("${database}DriverTest")
        tasks.named("test") { dependsOn(offline) }
    }
}

fun Project.checkDatabaseClasspath(config: Configuration, driver: MinimalExternalModuleDependency? = null) {
    val owner = name
    rootProject.tasks.named<CheckDatabaseDependencies>("checkDatabaseDependencies") {
        classpath(owner, config, driver?.module?.name)
    }
}
