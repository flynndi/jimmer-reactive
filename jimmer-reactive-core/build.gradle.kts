plugins {
    `java-library`
}

dependencies {
    api(project(":jimmer-reactive-sql"))
    // Jimmer APT emits Jackson annotations on the consumer's generated model classes.
    api(libs.jackson.annotations)
}
