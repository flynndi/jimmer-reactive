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
    testImplementation(libs.vertx.pg.client)
    testImplementation(project(":jimmer-reactive-sql-test:jimmer-reactive-sql-test-model"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.test {
    val configured = providers.environmentVariable("JIMMER_TEST_PG_URI").map { it.isNotBlank() }.orElse(false)
    systemProperty("jimmer.test.requirePostgres", providers.gradleProperty("requirePostgres").isPresent)
    inputs.property("postgresConfigured", configured)
    // A previous database run cannot establish the state of a live server.
    outputs.upToDateWhen { !configured.get() }
}
