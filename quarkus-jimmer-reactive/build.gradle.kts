// Quarkus augments one test application per project from testRuntimeClasspath.
// Register the extensions there so @TestProfile can select pools in each suite.
configure(listOf(project("integration-tests-java"), project("integration-tests-kotlin"))) {
    plugins.withId("java") {
        dependencies {
            add("testImplementation", testFixtures(project(":jimmer-reactive-sql")))
            add("testImplementation", libs.quarkus.reactive.mysql.client)
            add("testImplementation", libs.quarkus.reactive.mssql.client)
            "testImplementation"(libs.quarkus.reactive.oracle.client) {
                // Quarkus supplies ojdbc17, which overlaps Vert.x's ojdbc11.
                exclude(group = "com.oracle.database.jdbc", module = "ojdbc11")
            }
        }

        tasks.withType<Test>().configureEach {
            systemProperty("java.util.logging.manager", "org.jboss.logmanager.LogManager")
        }
    }
}
