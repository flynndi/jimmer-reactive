plugins {
    `java-library`
    `java-test-fixtures`
    alias(libs.plugins.kotlin.jvm)
}

isolatedTest("jackson2Test", libs.jackson2.databind, offline = true)

isolatedTest("jackson3Test", libs.jackson3.databind, offline = true)

// Ordinary lifecycle tests need JSON. Keep the driver startup tests free of Databind.
val lifecycleRuntime = configurations.dependencyScope("lifecycleRuntime").get()

configurations.testRuntimeClasspath { extendsFrom(lifecycleRuntime) }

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
    testImplementation(libs.reactor.test)
    testImplementation(libs.r2dbc.pool)
    testFixturesApi(testFixtures(project(":jimmer-reactive-sql")))
    // Only the two WebFlux applications supply these dependencies at runtime.
    testFixturesCompileOnly(libs.spring.boot.starter.webflux)
    testFixturesCompileOnly(libs.spring.test)
    testFixturesImplementation(libs.junit.jupiter.api)
    testFixturesImplementation(libs.reactor.test)
    testFixturesRuntimeOnly(libs.r2dbc.pool)
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
    lifecycleRuntime(libs.jackson3.databind)
    "postgresTestRuntimeClasspath"(libs.bundles.jackson.databind)
}
