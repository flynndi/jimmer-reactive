plugins {
    `java-library`
    `java-test-fixtures`
    alias(libs.plugins.kotlin.jvm)
}

dependencies {
    api(platform(libs.spring.boot.bom))
    api(libs.spring.boot.starter.r2dbc)
    api(project(":jimmer-reactive-r2dbc"))
    api(libs.reactor.core)
    // Kotlin 2.1 cannot read the 2.4 stdlib metadata selected by Spring Boot.
    compileOnly(enforcedPlatform(libs.kotlin.bom))
    compileOnly(project(":jimmer-reactive-sql-kotlin"))
    compileOnly(libs.jackson2.databind)
    compileOnly(libs.jackson3.databind)
    annotationProcessor(libs.spring.boot.configuration.processor)

    testAnnotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }
    testFixturesImplementation(libs.junit.jupiter.api)
    testFixturesImplementation(testFixtures(project(":jimmer-reactive-sql")))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.reactor.test)
    testImplementation(libs.r2dbc.pool)
    testImplementation(testFixtures(project(":jimmer-reactive-sql")))
    testRuntimeOnly(libs.junit.platform.launcher)
    testImplementation(libs.jackson2.databind)
    testImplementation(libs.jackson3.databind)
    testRuntimeOnly(libs.r2dbc.postgresql)
}

// Keep standalone driver tests independent of the optional JSON codecs.
for (database in listOf("h2", "mysql", "mariadb", "sqlserver", "oracle")) {
    configurations.named("${database}TestRuntimeClasspath") { exclude(module = "jackson-databind") }
}
