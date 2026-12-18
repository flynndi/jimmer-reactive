plugins {
    `java-library`
    `java-test-fixtures`
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.quarkus.extension)
}

// Quarkus infers the test-fixtures classifier from the Gradle project name, not the published artifact ID.
tasks.named<Jar>("testFixturesJar") { archiveBaseName.set(project.name) }

quarkusExtension {
    deploymentModule.set(":quarkus-jimmer-reactive:deployment")
}

dependencies {
    api(platform(libs.quarkus.bom))
    api(project(":jimmer-reactive-sql"))
    api(libs.mutiny)
    compileOnly(project(":jimmer-reactive-sql-kotlin"))
    compileOnly(libs.jackson3.databind)
    compileOnly(libs.jackson2.databind)
    implementation(project(":jimmer-reactive-vertx"))
    implementation(libs.quarkus.reactive.datasource)
    implementation(libs.quarkus.reactive.transactions)

    testFixturesCompileOnly(libs.quarkus.junit)
    testFixturesCompileOnly(libs.jackson3.databind)
    testFixturesAnnotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }
}
