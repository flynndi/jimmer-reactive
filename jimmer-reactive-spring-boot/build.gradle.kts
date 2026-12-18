plugins {
    alias(libs.plugins.spring.boot) apply false
    alias(libs.plugins.graalvm.native) apply false
}

val starter = project("jimmer-reactive-spring-boot-starter")
val javaApp = project("integration-tests-java")
val kotlinApp = project("integration-tests-kotlin")
val nativeResources = javaApp.layout.projectDirectory.dir("src/native/resources")
val nativeBuild = providers.gradleProperty("native").isPresent

val database = if (nativeBuild) providers.gradleProperty("nativeDatabase").orElse("postgresql").get() else "h2"
val driver =
    when (database) {
        "postgresql" -> libs.r2dbc.postgresql
        "mysql" -> libs.r2dbc.mysql
        "mariadb" -> libs.r2dbc.mariadb
        "sqlserver" -> libs.r2dbc.mssql
        "oracle" -> libs.r2dbc.oracle
        "h2" -> libs.r2dbc.h2
        else -> error("Unsupported nativeDatabase: $database")
    }

configure(listOf(starter, javaApp, kotlinApp)) {
    plugins.withId("java") {
        databaseTest("postgres", libs.r2dbc.postgresql, driverTests = project == starter)
        databaseTest("h2", libs.r2dbc.h2)
        if (project != javaApp) {
            databaseTest("mysql", libs.r2dbc.mysql)
            databaseTest("mariadb", libs.r2dbc.mariadb)
            databaseTest("sqlserver", libs.r2dbc.mssql)
            databaseTest("oracle", libs.r2dbc.oracle)
        }
        checkDatabaseClasspath(configurations["testRuntimeClasspath"])
    }
}

configure(listOf(javaApp, kotlinApp)) {
    plugins.withId("java") {
        // Boot snapshots runtimeClasspath for AOT. Keep the example driver out of isolated test suites.
        val appDriver = configurations.dependencyScope("appDriver").get()
        configurations["runtimeClasspath"].extendsFrom(appDriver)
        checkDatabaseClasspath(configurations["runtimeClasspath"], driver.get())

        apply(plugin = "org.springframework.boot")
        if (nativeBuild) {
            apply(plugin = "org.graalvm.buildtools.native")
            checkDatabaseClasspath(configurations["processAotClasspath"], driver.get())
            // Netty's ResourceLeakDetector looks up exclusions with getDeclaredMethods().
            extensions.configure<SourceSetContainer> { named("main") { resources.srcDir(nativeResources) } }
            tasks.named("processAot") { inputs.property("nativeDatabase", database) }
            if (database == "sqlserver") {
                // SQL Server negotiates a code page (e.g. Cp1252) from the database collation at login.
                extensions.configure<org.graalvm.buildtools.gradle.dsl.GraalVMExtension> {
                    binaries.named("main") { buildArgs("-H:+AddAllCharsets") }
                }
            }
        }

        dependencies {
            add("implementation", starter)
            add("implementation", libs.spring.boot.starter.webflux)
            add(appDriver.name, driver)
            add("testImplementation", testFixtures(starter))
            add("testImplementation", libs.spring.test)
            add("testImplementation", libs.junit.jupiter)
            add("testRuntimeOnly", libs.junit.platform.launcher)
        }
    }
}
