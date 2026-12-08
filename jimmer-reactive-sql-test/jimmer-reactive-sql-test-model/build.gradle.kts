plugins {
    `java-library`
}

dependencies {
    api(project(":jimmer-reactive-sql-test:jimmer-reactive-sql-test-model-base"))
    compileOnly(libs.lombok)
    annotationProcessor(libs.lombok)
    annotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }
    annotationProcessor(files("src/main/dto-bundle"))

    compileOnly(libs.bundles.jackson)
    compileOnly(libs.javax.validation.api)
    compileOnly(libs.jetbrains.annotations)
    compileOnly(libs.postgresql)
}

tasks.compileJava {
    options.compilerArgs.addAll(
        listOf(
            "-Ajimmer.dto.fieldVisibility=protected",
            "-Ajimmer.jackson3=true"
        )
    )
    inputs.dir("src/main/dto")
}
