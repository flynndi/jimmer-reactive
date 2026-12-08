plugins {
    `java-library`
}

dependencies {
    api(project(":jimmer-reactive-sql"))
    annotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }
}
