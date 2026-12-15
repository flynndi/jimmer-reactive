plugins {
    alias(libs.plugins.kotlin.jvm)
}

dependencies {
    // Compile against the repository Kotlin version, run with Spring Boot's BOM.
    testCompileOnly(enforcedPlatform(libs.kotlin.bom))
    testImplementation(testFixtures(project(":jimmer-reactive-spring-boot:jimmer-reactive-spring-boot-starter")))
    testImplementation(project(":jimmer-reactive-sql-kotlin"))
    testImplementation(testFixtures(project(":jimmer-reactive-sql-kotlin")))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
    testImplementation(libs.kotlinx.coroutines.reactor)
}
