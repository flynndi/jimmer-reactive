plugins {
    java
    alias(libs.plugins.quarkus.application)
    alias(libs.plugins.kotlin.jvm)
}

// Keep the source-compatibility compiler out of the Quarkus application and its platform BOM.
val consumerCompiler by configurations.creating {
    isCanBeConsumed = false
}

dependencies {
    consumerCompiler(libs.kotlin.compiler.embeddable)
    implementation(enforcedPlatform(libs.quarkus.bom))
    implementation(project(":quarkus-jimmer-reactive:runtime"))
    implementation(project(":jimmer-reactive-sql-kotlin"))
    implementation(project(":jimmer-reactive-sql-test:jimmer-reactive-sql-test-kotlin"))
    implementation(libs.quarkus.reactive.pg.client)
    implementation(libs.quarkus.reactive.transactions)
    runtimeOnly(libs.quarkus.kotlin)

    testImplementation(libs.quarkus.junit)
    testImplementation(project(":jimmer-reactive-vertx"))
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.test {
    inputs.files(consumerCompiler).withNormalizer(ClasspathNormalizer::class)
    val compilerPath = consumerCompiler
    doFirst {
        systemProperty("jimmer.test.consumerCompiler", compilerPath.asPath)
    }
    systemProperty("java.util.logging.manager", "org.jboss.logmanager.LogManager")
}
