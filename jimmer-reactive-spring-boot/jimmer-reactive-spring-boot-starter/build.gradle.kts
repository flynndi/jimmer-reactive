plugins {
    `java-library`
    `java-test-fixtures`
    alias(libs.plugins.kotlin.jvm)
}

testSuite("jackson2Test", offline = true).dependencies { implementation(libs.jackson2.databind) }

testSuite("jackson3Test", offline = true).dependencies { implementation(libs.jackson3.databind) }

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

    for (source in listOf("test", "postgresTest")) {
        "${source}AnnotationProcessor"(libs.jimmer.apt) {
            exclude(group = "org.springframework", module = "spring-core")
        }
        "${source}Implementation"(libs.reactor.test)
        "${source}Implementation"(libs.r2dbc.pool)
    }
    testFixturesApi(testFixtures(project(":jimmer-reactive-sql")))
    // Only the two WebFlux applications supply these dependencies at runtime.
    testFixturesCompileOnly(libs.spring.boot.starter.webflux)
    testFixturesCompileOnly(libs.spring.test)
    testFixturesImplementation(libs.junit.jupiter.api)
    testFixturesImplementation(libs.reactor.test)
    testFixturesRuntimeOnly(libs.r2dbc.pool)
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
    testRuntimeOnly(libs.jackson3.databind)
    "mysqlTestImplementation"(libs.r2dbc.pool)
    "postgresTestImplementation"(libs.jackson2.databind)
    "postgresTestImplementation"(libs.jackson3.databind)
}
