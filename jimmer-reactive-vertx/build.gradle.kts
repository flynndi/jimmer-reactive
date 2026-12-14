plugins {
    `java-library`
}

dependencies {
    api(project(":jimmer-reactive-sql"))
    api(libs.vertx.sql.client)

    testAnnotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }
    // PgException exposes the PostgreSQL constraint name and relation. The application supplies its driver.
    compileOnly(libs.vertx.pg.client)
    // MySQLClient exposes the generated ID as a RowSet property.
    compileOnly(libs.vertx.mysql.client)
    testCompileOnly(libs.vertx.mysql.client)
    testCompileOnly(libs.vertx.mssql.client)
    // Keep Oracle and its JDBC implementation off the default runtime classpath.
    compileOnly(libs.vertx.oracle.client) { isTransitive = false }
    testCompileOnly(libs.vertx.oracle.client) { isTransitive = false }
    testImplementation(libs.vertx.pg.client)
    testImplementation(testFixtures(project(":jimmer-reactive-sql")))
    testImplementation(project(":jimmer-reactive-sql-test:jimmer-reactive-sql-test-model"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
}
