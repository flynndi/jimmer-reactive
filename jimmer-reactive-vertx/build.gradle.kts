plugins {
    `java-library`
}

dependencies {
    api(project(":jimmer-reactive-core"))
    api(libs.vertx.sql.client)

    testAnnotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
}
