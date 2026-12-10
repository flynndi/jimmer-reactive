plugins {
    `java-library`
}

dependencies {
    implementation(platform(libs.quarkus.bom))
    api(project(":quarkus-jimmer-reactive:runtime"))
    implementation(libs.quarkus.reactive.datasource.deployment)
    implementation(libs.quarkus.reactive.transactions.deployment)

    testImplementation(libs.quarkus.junit.internal)
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.test {
    systemProperty("java.util.logging.manager", "org.jboss.logmanager.LogManager")
}
