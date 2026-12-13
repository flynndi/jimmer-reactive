plugins {
    alias(libs.plugins.kotlin.jvm)
}

dependencies {
    // Compile the KSP consumer with the repository compiler, run with Spring Boot's BOM.
    testCompileOnly(enforcedPlatform(libs.kotlin.bom))
    testImplementation(project(":jimmer-reactive-spring-boot:jimmer-reactive-spring-boot-starter"))
    testImplementation(testFixtures(project(":jimmer-reactive-spring-boot:jimmer-reactive-spring-boot-starter")))
    testImplementation(project(":jimmer-reactive-sql-kotlin"))
    testImplementation(project(":jimmer-reactive-sql-test:jimmer-reactive-sql-test-kotlin"))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.kotlin.reflect)
    testImplementation(libs.kotlinx.coroutines.reactor)
    testRuntimeOnly(libs.junit.platform.launcher)
    testRuntimeOnly(libs.r2dbc.postgresql)
}
