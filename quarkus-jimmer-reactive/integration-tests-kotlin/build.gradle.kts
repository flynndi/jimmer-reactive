plugins {
    java
    alias(libs.plugins.quarkus.application)
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.ksp)
}

// Keep the source-compatibility compiler out of the Quarkus application and its platform BOM.
val consumerCompiler =
    configurations.create("consumerCompiler") {
        isCanBeConsumed = false
    }

quarkusDatabaseTests("postgres", "mysql", "mariadb", "sqlserver", "oracle")

dependencies {
    consumerCompiler(libs.kotlin.compiler.embeddable)
    implementation(enforcedPlatform(libs.quarkus.bom))
    implementation(project(":quarkus-jimmer-reactive:runtime"))
    implementation(project(":jimmer-reactive-sql-kotlin"))
    implementation(libs.quarkus.config.yaml)
    implementation(libs.quarkus.jdbc.h2)
    implementation(libs.quarkus.kotlin)
    implementation(libs.quarkus.reactive.datasource)
    implementation(libs.quarkus.rest.jackson)
    implementation(libs.vertx.jdbc.client) { exclude(group = "com.oracle.database.jdbc", module = "ojdbc11") }
    ksp(libs.jimmer.ksp)
    ksp(files("src/main/dto"))

    testImplementation(testFixtures(project(":quarkus-jimmer-reactive:runtime")))
    testImplementation(testFixtures(project(":jimmer-reactive-sql-kotlin")))
    testImplementation(libs.quarkus.junit)
    testImplementation(libs.quarkus.reactive.pg.client)
    testImplementation(project(":jimmer-reactive-vertx"))
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.test {
    inputs.files(consumerCompiler).withNormalizer(ClasspathNormalizer::class)
    val compilerPath = consumerCompiler
    doFirst {
        systemProperty("jimmer.test.consumerCompiler", compilerPath.asPath)
    }
}
