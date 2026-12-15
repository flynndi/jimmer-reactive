plugins {
    alias(libs.plugins.kotlin.jvm)
    `java-test-fixtures`
}

// Compile the KSP consumer with the repository compiler, run with Spring Boot's BOM.
configurations.matching { it.name.endsWith("CompileOnly") }.configureEach { extendsFrom(configurations.compileOnly.get()) }

dependencies {
    compileOnly(enforcedPlatform(libs.kotlin.bom))
    testFixturesApi(testFixtures(project(":jimmer-reactive-spring-boot:jimmer-reactive-spring-boot-starter")))
    testFixturesApi(project(":jimmer-reactive-sql-kotlin"))
    testFixturesApi(testFixtures(project(":jimmer-reactive-sql-kotlin")))
    testFixturesImplementation(libs.junit.jupiter.api)
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
    "postgresTestImplementation"(libs.kotlinx.coroutines.reactor)
}
