plugins {
    `java-library`
}

// Only the forked JDBC reference process receives these dependencies.
val jdbcReference by configurations.creating {
    isCanBeConsumed = false
}

dependencies {
    jdbcReference(libs.postgresql)
    jdbcReference(libs.jackson3.databind)

    api(project(":jimmer-reactive-core"))
    api(libs.vertx.sql.client)

    testAnnotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }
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
    if (configured.get()) {
        val referenceClasspath = classpath + jdbcReference
        doFirst { systemProperty("jimmer.test.jdbcClasspath", referenceClasspath.asPath) }
    }
    // A previous database run cannot establish the state of a live server.
    outputs.upToDateWhen { !configured.get() }
}
