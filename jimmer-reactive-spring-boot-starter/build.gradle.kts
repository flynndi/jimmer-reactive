plugins {
    `java-library`
}

dependencies {
    api(platform(libs.spring.boot.bom))
    api(libs.spring.boot.starter.r2dbc)
    api(project(":jimmer-reactive-r2dbc"))
    api(libs.reactor.core)
    compileOnly(libs.jackson2.databind)
    compileOnly(libs.jackson3.databind)
    annotationProcessor(libs.spring.boot.configuration.processor)

    testImplementation(project(":jimmer-reactive-sql-test:jimmer-reactive-sql-test-model"))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.reactor.test)
    testImplementation(libs.r2dbc.pool)
    testImplementation(testFixtures(project(":jimmer-reactive-sql")))
    testRuntimeOnly(libs.junit.platform.launcher)
    testImplementation(libs.jackson2.databind)
    testImplementation(libs.jackson3.databind)
    testRuntimeOnly(libs.r2dbc.postgresql)
}
