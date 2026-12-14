// KSP uses Kotlin 2.1. Compile against matching metadata and leave runtime versions to Quarkus.
val kotlinVersion = libs.versions.kotlin.get()

subprojects {
    plugins.withId("org.jetbrains.kotlin.jvm") {
        configurations
            .matching { it.name == "compileClasspath" || it.name == "testCompileClasspath" }
            .configureEach {
                resolutionStrategy.force(
                    "org.jetbrains.kotlin:kotlin-stdlib:$kotlinVersion",
                    "org.jetbrains.kotlin:kotlin-reflect:$kotlinVersion",
                )
            }
    }
}

val optionalDatabases = listOf("MySql", "MariaDb", "SqlServer", "Oracle")
val enabledDatabases = optionalDatabases.filter { providers.gradleProperty("require$it").isPresent }

configure(listOf(project("integration-tests-java"), project("integration-tests-kotlin"))) {
    plugins.withId("java") {
        dependencies {
            if ("MySql" in enabledDatabases || "MariaDb" in enabledDatabases) {
                add("testImplementation", libs.quarkus.reactive.mysql.client)
            }
            if ("SqlServer" in enabledDatabases) {
                add("testImplementation", libs.quarkus.reactive.mssql.client)
            }
            if ("Oracle" in enabledDatabases) {
                "testImplementation"(libs.quarkus.reactive.oracle.client) {
                    // Quarkus already supplies ojdbc17. Vert.x also brings ojdbc11 with the same classes.
                    exclude(group = "com.oracle.database.jdbc", module = "ojdbc11")
                }
            }
            add("testImplementation", testFixtures(project(":jimmer-reactive-sql")))
        }

        tasks.named<Test>("test") {
            if (enabledDatabases.isNotEmpty()) {
                outputs.upToDateWhen { false }
                outputs.doNotCacheIf("Uses live databases") { true }
            }
            for (database in optionalDatabases - enabledDatabases) {
                exclude("**/${database}DataSourceTest*.class", "**/${database}KotlinDatabaseTest*.class")
            }
            systemProperty("java.util.logging.manager", "org.jboss.logmanager.LogManager")
        }
    }
}
