plugins {
    java
    alias(libs.plugins.quarkus.application)
}

dependencies {
    implementation(enforcedPlatform(libs.quarkus.bom))
    implementation(project(":quarkus-jimmer-reactive:runtime"))
    implementation(libs.quarkus.reactive.pg.client)
    implementation(libs.quarkus.reactive.transactions)
    implementation(libs.quarkus.reactive.transactions)
    annotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }

    testImplementation(libs.quarkus.junit)
    testImplementation(project(":jimmer-reactive-vertx"))
    testRuntimeOnly(libs.jackson2.databind)
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.test {
    systemProperty("java.util.logging.manager", "org.jboss.logmanager.LogManager")
}
