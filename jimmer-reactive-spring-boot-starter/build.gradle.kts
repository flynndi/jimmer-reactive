plugins {
    `java-library`
}

dependencies {
    api(platform(libs.spring.boot.bom))
    api(libs.spring.boot.starter.r2dbc)
    api(project(":jimmer-reactive-r2dbc"))
    api(libs.reactor.core)

    testImplementation(project(":jimmer-reactive-sql-test:jimmer-reactive-sql-test-model"))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.reactor.test)
    testImplementation(libs.r2dbc.pool)
    testImplementation(testFixtures(project(":jimmer-reactive-sql")))
    testRuntimeOnly(libs.junit.platform.launcher)
    testRuntimeOnly(libs.jackson3.databind)
    testRuntimeOnly(libs.r2dbc.postgresql)
}
