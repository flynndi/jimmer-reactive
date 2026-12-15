plugins {
    `java-library`
    `java-test-fixtures`
}

databaseTest("postgres", libs.vertx.pg.client, driverTests = true)

databaseTest("mysql", libs.vertx.mysql.client, driverTests = true)

databaseTest("mariadb", libs.vertx.mysql.client)

databaseTest("sqlserver", libs.vertx.mssql.client)

databaseTest("oracle", libs.vertx.oracle.client, driverTests = true)

checkDatabaseClasspath(configurations.testRuntimeClasspath.get())

dependencies {
    api(project(":jimmer-reactive-sql"))
    api(libs.vertx.sql.client)

    // The application supplies its driver.
    compileOnly(libs.vertx.pg.client)
    compileOnly(libs.vertx.mysql.client)
    compileOnly(libs.vertx.oracle.client) { isTransitive = false }

    testFixturesApi(testFixtures(project(":jimmer-reactive-sql")))
    for (source in listOf("testFixtures", "test", "postgresTest")) {
        "${source}AnnotationProcessor"(libs.jimmer.apt) {
            exclude(group = "org.springframework", module = "spring-core")
        }
    }
    testFixturesImplementation(platform(libs.junit.bom))
    testFixturesImplementation(libs.junit.jupiter.api)
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
}
