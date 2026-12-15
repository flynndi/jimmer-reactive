import com.diffplug.gradle.spotless.SpotlessExtension
import com.vanniktech.maven.publish.MavenPublishBaseExtension
import org.gradle.api.component.AdhocComponentWithVariants

plugins {
    base
    alias(libs.plugins.maven.publish) apply false
    alias(libs.plugins.spotless) apply false
    alias(libs.plugins.kotlin.jvm) apply false
}

val eclipseFormatterVersion = libs.versions.eclipse.formatter.get()
val ktfmtVersion = libs.versions.ktfmt.get()

allprojects {
    group = providers.gradleProperty("GROUP_ID").get()
    version = providers.gradleProperty("VERSION").get()

    apply(plugin = "com.diffplug.spotless")
    extensions.configure<SpotlessExtension> {
        java {
            // Includes test fixtures and the shared WebFlux contract, excluding generated sources.
            target("src/*/java/**/*.java")
            eclipse(eclipseFormatterVersion).configFile(rootProject.file("gradle/formatting/eclipse-format.xml"))
            importOrder("java", "javax", "jakarta", "org", "com")
            removeUnusedImports()
            trimTrailingWhitespace()
            endWithNewline()
        }
        kotlin {
            // Jimmer tuple extensions also live alongside Java sources.
            target("src/*/kotlin/**/*.kt", "src/*/java/**/*.kt", "buildSrc/src/main/kotlin/**/*.kt")
            ktfmt(ktfmtVersion).kotlinlangStyle().configure { it.setMaxWidth(128) }
        }
        kotlinGradle {
            target("*.gradle.kts", "buildSrc/*.gradle.kts")
            ktfmt(ktfmtVersion).kotlinlangStyle().configure { it.setMaxWidth(128) }
        }
    }
}

subprojects {
    plugins.withId("java") {
        extensions.configure<JavaPluginExtension> {
            toolchain.languageVersion.set(JavaLanguageVersion.of(21))
        }
        tasks.named<Jar>("jar") {
            from(rootProject.files("LICENSE", "NOTICE")) {
                into("META-INF")
            }
        }
    }

    tasks.withType<JavaCompile>().configureEach {
        options.encoding = "UTF-8"
        options.compilerArgs.add("-parameters")
    }
    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        systemProperty("user.timezone", "Asia/Shanghai")
    }
}

val checkDatabaseDependencies = tasks.register<CheckDatabaseDependencies>("checkDatabaseDependencies")

// Spring and the Kotlin adapter still use tagged tests until their suites migrate in TI.
configure(listOf(project(":jimmer-reactive-sql-kotlin")) + project(":jimmer-reactive-spring-boot").subprojects) {
    tasks.withType<Test>().configureEach {
        if (name == "test" && !providers.gradleProperty("requirePostgres").isPresent) {
            useJUnitPlatform { excludeTags("postgres") }
        } else {
            outputs.upToDateWhen { false }
            outputs.doNotCacheIf("Uses a live database") { true }
        }
    }
}

fun Project.registerDatabaseTest(database: String) {
    plugins.withId("java") {
        val tests = the<SourceSetContainer>().named("test")
        tasks.register<Test>("${database}Test") {
            group = "verification"
            description = "Runs the $database integration tests with the selected driver."
            testClassesDirs = tests.get().output.classesDirs
            classpath = tests.get().runtimeClasspath
            useJUnitPlatform { includeTags(database) }
        }
    }
}

// Use the same fixtures but load only the driver under test.
fun Project.registerIsolatedDatabaseTest(
    prefix: String,
    driver: MinimalExternalModuleDependency,
    postgres: MinimalExternalModuleDependency,
) {
    val database = prefix.lowercase()
    registerDatabaseTest(database)
    plugins.withId("java") {
        val sources = the<SourceSetContainer>()
        val runtime =
            configurations.create("${database}TestRuntimeClasspath") {
                isCanBeConsumed = false
                extendsFrom(configurations.getByName("testRuntimeClasspath"))
                attributes { attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage.JAVA_RUNTIME)) }
                exclude(group = postgres.module.group, module = postgres.module.name)
            }
        dependencies.add(runtime.name, driver)
        checkDatabaseClasspath(runtime, driver)
        // JUnit resolves driver-specific test classes before applying tag filters.
        val patterns = listOf("**/${prefix}*Test.class", "**/${prefix}*TestSupport.class")
        tasks.withType<Test>().configureEach {
            if (name == "${database}Test") {
                include(patterns)
                classpath = sources.getByName("test").output + sources.getByName("main").output + runtime
            } else {
                exclude(patterns)
            }
        }
    }
}

for (module in
    listOf(
        project(":jimmer-reactive-spring-boot:jimmer-reactive-spring-boot-starter"),
        project(":jimmer-reactive-spring-boot:jimmer-reactive-spring-boot-starter-test-kotlin"),
    )) {
    module.plugins.withId("java") {
        module.checkDatabaseClasspath(module.configurations.getByName("testRuntimeClasspath"), libs.r2dbc.postgresql.get())
    }
    module.registerIsolatedDatabaseTest("H2", libs.r2dbc.h2.get(), libs.r2dbc.postgresql.get())
    module.registerIsolatedDatabaseTest("MySql", libs.r2dbc.mysql.get(), libs.r2dbc.postgresql.get())
    module.registerIsolatedDatabaseTest("MariaDb", libs.r2dbc.mariadb.get(), libs.r2dbc.postgresql.get())
    module.registerIsolatedDatabaseTest("SqlServer", libs.r2dbc.mssql.get(), libs.r2dbc.postgresql.get())
    module.registerIsolatedDatabaseTest("Oracle", libs.r2dbc.oracle.get(), libs.r2dbc.postgresql.get())
}

fun Project.publishLibrary(summary: String, artifact: String = name) {
    val library = this
    checkDatabaseDependencies.configure { publication(library, artifact) }
    // Fixtures are for project dependencies only. Keep their test BOM and libraries out of consumer metadata.
    plugins.withId("java-test-fixtures") {
        afterEvaluate {
            val component = components.getByName("java") as AdhocComponentWithVariants
            configurations
                .filter { it.name.startsWith("testFixtures") && it.name.endsWith("Elements") }
                .forEach { variant -> component.withVariantsFromConfiguration(variant) { skip() } }
        }
    }
    pluginManager.apply("com.vanniktech.maven.publish")
    plugins.withId("java") {
        extensions.configure<BasePluginExtension> { archivesName.set(artifact) }
    }
    extensions.configure<MavenPublishBaseExtension> {
        publishToMavenCentral()
        signAllPublications()
        coordinates(library.group.toString(), artifact, library.version.toString())
        pom {
            name.set(artifact)
            description.set(summary)
        }
    }
}

project(":jimmer-reactive-sql").publishLibrary("Reactive SQL client and ORM for Jimmer")

project(":jimmer-reactive-sql-kotlin").publishLibrary("Kotlin DSL and coroutine support for Jimmer Reactive")

project(":jimmer-reactive-vertx").publishLibrary("Vert.x SQL client integration for Jimmer Reactive")

project(":jimmer-reactive-r2dbc").publishLibrary("R2DBC integration for Jimmer Reactive")

project(":jimmer-reactive-spring-boot:jimmer-reactive-spring-boot-starter")
    .publishLibrary("Spring Boot auto-configuration and Reactor clients for Jimmer Reactive")

project(":quarkus-jimmer-reactive:runtime")
    .publishLibrary("Quarkus extension and Mutiny clients for Jimmer Reactive", "quarkus-jimmer-reactive")

project(":quarkus-jimmer-reactive:deployment")
    .publishLibrary("Quarkus build-time integration for Jimmer Reactive", "quarkus-jimmer-reactive-deployment")
