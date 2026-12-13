plugins {
    `java-library`
}

dependencies {
    api(project(":jimmer-reactive-sql"))
    api(libs.r2dbc.spi)
    implementation(libs.reactor.core)

    testImplementation(project(":jimmer-reactive-sql-test:jimmer-reactive-sql-test-model"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
    testRuntimeOnly(libs.r2dbc.postgresql)
    testRuntimeOnly(libs.jackson3.databind)
}
