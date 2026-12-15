plugins {
    alias(libs.plugins.spring.boot) apply false
    alias(libs.plugins.graalvm.native) apply false
}

val starter = project("jimmer-reactive-spring-boot-starter")
val javaApp = project("integration-tests-java")
val kotlinApp = project("integration-tests-kotlin")
val sharedSources = javaApp.layout.projectDirectory.dir("src")
val nativeBuild = providers.gradleProperty("native").isPresent

val nativeDatabase = if (nativeBuild) providers.gradleProperty("nativeDatabase").orElse("postgresql").get() else "postgresql"
val driver =
    when (nativeDatabase) {
        "postgresql" -> libs.r2dbc.postgresql
        "mysql" -> libs.r2dbc.mysql
        "mariadb" -> libs.r2dbc.mariadb
        "sqlserver" -> libs.r2dbc.mssql
        "oracle" -> libs.r2dbc.oracle
        "h2" -> libs.r2dbc.h2
        else -> error("Unsupported nativeDatabase: $nativeDatabase")
    }

configure(listOf(starter, project("jimmer-reactive-spring-boot-starter-test-kotlin"))) {
    plugins.withId("java-test-fixtures") {
        databaseTest("postgres", libs.r2dbc.postgresql, driverTests = project == starter)
        databaseTest("h2", libs.r2dbc.h2)
        databaseTest("mysql", libs.r2dbc.mysql)
        databaseTest("mariadb", libs.r2dbc.mariadb)
        databaseTest("sqlserver", libs.r2dbc.mssql)
        databaseTest("oracle", libs.r2dbc.oracle)
        checkDatabaseClasspath(configurations["testRuntimeClasspath"])
    }
}

configure(listOf(javaApp, kotlinApp)) {
    plugins.withId("java") {
        apply(plugin = "org.springframework.boot")
        if (nativeBuild) {
            apply(plugin = "org.graalvm.buildtools.native")
            tasks.named("processAot") { inputs.property("nativeDatabase", nativeDatabase) }
            if (nativeDatabase == "sqlserver") {
                // SQL Server negotiates a code page (e.g. Cp1252) from the database collation at login.
                extensions.configure<org.graalvm.buildtools.gradle.dsl.GraalVMExtension> {
                    binaries.named("main") { buildArgs("-H:+AddAllCharsets") }
                }
            }
        }

        databaseTest("postgres", libs.r2dbc.postgresql)
        configurations.named("postgresTestImplementation") { extendsFrom(configurations["implementation"]) }
        // The HTTP contract always uses PostgreSQL, even when the native executable targets another database.
        if (nativeDatabase != "postgresql") {
            configurations.named("postgresTestRuntimeClasspath") { exclude(module = driver.get().name) }
        }
        extensions.configure<SourceSetContainer> {
            if (project == kotlinApp) {
                // Compile the HTTP test against the Kotlin application and its KSP model.
                named("postgresTest") { java.srcDir(sharedSources.dir("postgresTest/java")) }
            }
            if (nativeBuild) {
                // Netty's ResourceLeakDetector looks up exclusions with getDeclaredMethods().
                named("main") { resources.srcDir(sharedSources.dir("native/resources")) }
            }
        }

        dependencies {
            add("implementation", starter)
            add("implementation", libs.spring.boot.starter.webflux)
            add("runtimeOnly", driver)
            add("postgresTestImplementation", testFixtures(starter))
            add("postgresTestImplementation", libs.spring.test)
        }
    }
}
