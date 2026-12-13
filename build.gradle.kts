plugins {
    base
    alias(libs.plugins.kotlin.jvm) apply false
}

allprojects {
    group = "io.github.flynndi"
    version = "0.1-preview"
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

configure(listOf(
    project(":jimmer-reactive-vertx"),
    project(":jimmer-reactive-r2dbc"),
    project(":jimmer-reactive-spring-boot-starter"),
    project(":jimmer-reactive-spring-boot-starter-test-kotlin"),
    project(":jimmer-reactive-spring-boot-starter-integration-tests-java"),
    project(":jimmer-reactive-spring-boot-starter-integration-tests-kotlin"),
    project(":jimmer-reactive-sql-test:jimmer-reactive-sql-test-kotlin")
)) {
    tasks.withType<Test>().configureEach {
        val configured = providers.environmentVariable("JIMMER_TEST_PG_URI").map { it.isNotBlank() }.orElse(false)
        systemProperty("jimmer.test.requirePostgres", providers.gradleProperty("requirePostgres").isPresent)
        inputs.property("postgresConfigured", configured)
        // A previous database run cannot establish the state of a live server.
        outputs.upToDateWhen { !configured.get() }
    }
}
