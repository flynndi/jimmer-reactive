plugins {
    java
}

dependencies {
    annotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }
    testCompileOnly(libs.r2dbc.pool)
    "postgresTestRuntimeClasspath"(libs.r2dbc.pool)
}

configurations.testAnnotationProcessor { extendsFrom(configurations.annotationProcessor.get()) }
