import com.diffplug.gradle.spotless.SpotlessExtension
import com.google.devtools.ksp.gradle.KspAATask
import com.vanniktech.maven.publish.MavenPublishBaseExtension
import org.gradle.api.component.AdhocComponentWithVariants
import org.jetbrains.kotlin.gradle.tasks.KotlinCompile

plugins {
    base
    alias(libs.plugins.maven.publish) apply false
    alias(libs.plugins.spotless) apply false
    alias(libs.plugins.kotlin.jvm) apply false
    alias(libs.plugins.ksp) apply false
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

    val spotlessApply = tasks.named("spotlessApply")
    tasks.named("build") { dependsOn(project.allprojects.map { it.tasks.named("spotlessApply") }) }

    // Order source consumers without making standalone checks or compilation rewrite files.
    tasks.configureEach {
        if (this is SourceTask || this is KotlinCompile || this is KspAATask || this is Jar) {
            mustRunAfter(spotlessApply)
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

tasks.register("integrationTest") {
    group = "verification"
    description = "Runs the database suites, including framework and cross-database tests."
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
