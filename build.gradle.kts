import com.diffplug.gradle.spotless.SpotlessExtension
import com.vanniktech.maven.publish.MavenPublishBaseExtension
import groovy.json.JsonSlurper
import javax.xml.parsers.DocumentBuilderFactory
import org.gradle.api.artifacts.component.ModuleComponentIdentifier
import org.gradle.api.component.AdhocComponentWithVariants
import org.w3c.dom.Element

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
            target("src/*/kotlin/**/*.kt", "src/*/java/**/*.kt")
            ktfmt(ktfmtVersion).kotlinlangStyle().configure { it.setMaxWidth(128) }
        }
        kotlinGradle {
            target("*.gradle.kts")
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

configure(
    listOf(
        project(":jimmer-reactive-vertx"),
        project(":jimmer-reactive-r2dbc"),
        project(":jimmer-reactive-sql-test:jimmer-reactive-sql-test-kotlin"),
    ) + project(":jimmer-reactive-spring-boot").subprojects
) {
    tasks.withType<Test>().configureEach {
        if (name == "test" && !providers.gradleProperty("requirePostgres").isPresent) {
            useJUnitPlatform { excludeTags("postgres") }
        } else {
            outputs.upToDateWhen { false }
            outputs.doNotCacheIf("Uses a live database") { true }
        }
    }
}

// Select the driver by project and the database by task, e.g. :jimmer-reactive-vertx:postgresTest.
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

configure(listOf(project(":jimmer-reactive-r2dbc"), project(":jimmer-reactive-vertx"))) {
    registerDatabaseTest("postgres")
}

val testDrivers = mutableMapOf<Pair<Project, Configuration>, String>()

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
        testDrivers[project to runtime] = driver.module.name
        testDrivers[project to configurations.getByName("testRuntimeClasspath")] = postgres.module.name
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
        project(":jimmer-reactive-r2dbc"),
        project(":jimmer-reactive-spring-boot:jimmer-reactive-spring-boot-starter"),
        project(":jimmer-reactive-spring-boot:jimmer-reactive-spring-boot-starter-test-kotlin"),
    )) {
    module.registerIsolatedDatabaseTest("H2", libs.r2dbc.h2.get(), libs.r2dbc.postgresql.get())
    module.registerIsolatedDatabaseTest("MySql", libs.r2dbc.mysql.get(), libs.r2dbc.postgresql.get())
    module.registerIsolatedDatabaseTest("MariaDb", libs.r2dbc.mariadb.get(), libs.r2dbc.postgresql.get())
    module.registerIsolatedDatabaseTest("SqlServer", libs.r2dbc.mssql.get(), libs.r2dbc.postgresql.get())
    module.registerIsolatedDatabaseTest("Oracle", libs.r2dbc.oracle.get(), libs.r2dbc.postgresql.get())
}

for (prefix in listOf("MySql", "MariaDb")) {
    project(":jimmer-reactive-vertx")
        .registerIsolatedDatabaseTest(prefix, libs.vertx.mysql.client.get(), libs.vertx.pg.client.get())
}

project(":jimmer-reactive-vertx")
    .registerIsolatedDatabaseTest("SqlServer", libs.vertx.mssql.client.get(), libs.vertx.pg.client.get())

project(":jimmer-reactive-vertx")
    .registerIsolatedDatabaseTest("Oracle", libs.vertx.oracle.client.get(), libs.vertx.pg.client.get())

val libraries = mutableMapOf<Project, String>()

fun Project.publishLibrary(summary: String, artifact: String = name) {
    val library = this
    libraries[library] = artifact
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

// The same registrations select the publications and driver classpaths under verification.
tasks.register("checkDatabaseDependencies") {
    group = "verification"
    description =
        "Checks generated publication metadata, runtime dependencies and isolated database drivers without publishing."
    val drivers = testDrivers.values.toSet()

    fun verify(owner: String, source: String, modules: Set<String>, driver: String? = null) {
        val actual = modules.intersect(drivers)
        check(actual == setOfNotNull(driver)) { "$owner $source expected driver $driver, found $actual" }
        val forbidden = modules.filter {
            it == "jimmer-sql" ||
                it == "spring-jdbc" ||
                it in setOf("postgresql", "mysql-connector-j", "mariadb-java-client", "mssql-jdbc") ||
                (it.startsWith("ojdbc") && driver != "oracle-r2dbc" && driver != "vertx-oracle-client") ||
                (it.startsWith("spring-") && !owner.startsWith("jimmer-reactive-spring")) ||
                (it.startsWith("quarkus-") && !owner.startsWith("quarkus-")) ||
                (driver == null && it.startsWith("jimmer-reactive-sql-test"))
        }
        check(forbidden.isEmpty()) { "$owner $source includes $forbidden" }
    }

    fun verifyClasspath(owner: String, config: Configuration, driver: String? = null) {
        val name = config.name
        val modules =
            config.incoming.artifacts.resolvedArtifacts.map { artifacts ->
                artifacts.mapNotNull { (it.id.componentIdentifier as? ModuleComponentIdentifier)?.module }.toSet()
            }
        inputs.property("$owner-$name", modules)
        doLast { verify(owner, name, modules.get(), driver) }
    }

    for ((library, artifact) in libraries) {
        val dir = library.layout.buildDirectory.dir("publications/maven")
        val pom = dir.map { it.file("pom-default.xml").asFile }
        val metadata = dir.map { it.file("module.json").asFile }
        dependsOn(
            "${library.path}:generatePomFileForMavenPublication",
            "${library.path}:generateMetadataFileForMavenPublication",
        )
        inputs.files(pom, metadata)
        verifyClasspath(artifact, library.configurations.getByName("runtimeClasspath"))
        doLast {
            val document = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(pom.get())
            val dependencies = document.getElementsByTagName("dependency")
            val names =
                (0 until dependencies.length).map { index ->
                    val ids = (dependencies.item(index) as Element).getElementsByTagName("artifactId")
                    val id = ids.item(0).textContent
                    if (id == "jimmer-sql-kotlin") {
                        check((1 until ids.length).any { ids.item(it).textContent == "jimmer-sql" }) {
                            "$artifact POM lost jimmer-sql exclusion"
                        }
                    }
                    id
                }
            verify(artifact, "POM", names.toSet())
            val module = JsonSlurper().parse(metadata.get()) as Map<*, *>
            val variants = (module["variants"] as List<*>).filterIsInstance<Map<*, *>>()
            check(variants.any { it["name"] == "runtimeElements" }) { "$artifact missing runtimeElements" }
            for (variant in variants) {
                val name = variant["name"].toString()
                check(!name.startsWith("testFixtures")) { "$artifact published $name" }
                val deps = variant["dependencies"] as? List<*> ?: continue
                val ids =
                    deps.filterIsInstance<Map<*, *>>().map { dep ->
                        if (dep["module"] == "jimmer-sql-kotlin") {
                            val excludes = dep["excludes"] as? List<*> ?: emptyList<Any>()
                            check(excludes.any { (it as Map<*, *>)["module"] == "jimmer-sql" }) {
                                "$artifact $name lost jimmer-sql exclusion"
                            }
                        }
                        dep["module"].toString()
                    }
                verify(artifact, name, ids.toSet())
            }
        }
    }
    for ((path, driver) in testDrivers) {
        verifyClasspath(path.first.name, path.second, driver)
    }
}
