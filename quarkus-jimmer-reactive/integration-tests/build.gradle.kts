plugins {
    java
    alias(libs.plugins.quarkus.application)
}

dependencies {
    implementation(enforcedPlatform(libs.quarkus.bom))
    implementation(project(":quarkus-jimmer-reactive:runtime"))
    implementation(libs.quarkus.reactive.pg.client)
    annotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }

    testImplementation(libs.quarkus.junit)
    testImplementation(libs.quarkus.reactive.transactions)
    testImplementation(project(":jimmer-reactive-vertx"))
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.test {
    systemProperty("java.util.logging.manager", "org.jboss.logmanager.LogManager")
}
