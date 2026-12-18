plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.ksp)
}

dependencies {
    implementation(project(":jimmer-reactive-sql-kotlin"))
    implementation(libs.kotlinx.coroutines.reactor)
    ksp(libs.jimmer.ksp)
    ksp(files("src/main/dto"))
    testImplementation(testFixtures(project(":jimmer-reactive-sql-kotlin")))
}

val javaExample = project(":jimmer-reactive-spring-boot:integration-tests-java")

tasks.processResources { from(javaExample.layout.projectDirectory.file("src/main/resources/schema.sql")) }
