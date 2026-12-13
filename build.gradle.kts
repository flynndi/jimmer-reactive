import com.diffplug.gradle.spotless.SpotlessExtension

plugins {
    base
    alias(libs.plugins.spotless) apply false
    alias(libs.plugins.kotlin.jvm) apply false
}

val eclipseFormatterVersion = libs.versions.eclipse.formatter.get()
val ktfmtVersion = libs.versions.ktfmt.get()

allprojects {
    group = "io.github.flynndi"
    version = "0.1-preview"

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
        val configured = providers.environmentVariable("JIMMER_TEST_PG_URI").map { it.isNotBlank() }.orElse(false)
        systemProperty("jimmer.test.requirePostgres", providers.gradleProperty("requirePostgres").isPresent)
        inputs.property("postgresConfigured", configured)
        // A previous database run cannot establish the state of a live server.
        outputs.upToDateWhen { !configured.get() }
    }
}
