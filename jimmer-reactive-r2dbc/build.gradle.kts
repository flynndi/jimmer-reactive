plugins {
    `java-library`
}

dependencies {
    api(project(":jimmer-reactive-sql"))
    api(libs.r2dbc.spi)
    api(libs.reactor.core)
    compileOnly(libs.r2dbc.postgresql)

    testAnnotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }
    testImplementation(testFixtures(project(":jimmer-reactive-sql")))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
    testRuntimeOnly(libs.r2dbc.postgresql)
    testRuntimeOnly(libs.jackson3.databind)
}
