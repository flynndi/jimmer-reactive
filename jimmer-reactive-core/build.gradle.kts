plugins {
    `java-library`
}

dependencies {
    api(project(":jimmer-reactive-sql"))
    // Jimmer APT emits Jackson annotations on the consumer's generated model classes.
    api(libs.jackson.annotations)

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
}
