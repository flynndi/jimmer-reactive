plugins {
    `java-library`
    `java-test-fixtures`
}

databaseTest("h2", libs.r2dbc.h2)

databaseTest("mysql", libs.r2dbc.mysql)

databaseTest("mariadb", libs.r2dbc.mariadb)

databaseTest("sqlserver", libs.r2dbc.mssql)

databaseTest("oracle", libs.r2dbc.oracle)

databaseTest("postgres", libs.r2dbc.postgresql)

checkDatabaseClasspath(configurations.testRuntimeClasspath.get())

dependencies {
    api(project(":jimmer-reactive-sql"))
    api(libs.r2dbc.spi)
    api(libs.reactor.core)
    compileOnly(libs.r2dbc.postgresql)

    testFixturesApi(testFixtures(project(":jimmer-reactive-sql")))
    for (source in listOf("testFixtures", "postgresTest")) {
        "${source}AnnotationProcessor"(libs.jimmer.apt) {
            exclude(group = "org.springframework", module = "spring-core")
        }
    }
    testFixturesImplementation(platform(libs.junit.bom))
    testFixturesImplementation(libs.junit.jupiter.api)
    testFixturesRuntimeOnly(libs.jackson3.databind)
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
}
