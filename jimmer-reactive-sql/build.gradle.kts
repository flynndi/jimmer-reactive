plugins {
    `java-library`
    `java-test-fixtures`
    alias(libs.plugins.kotlin.jvm)
    antlr
}

kotlin {
    compilerOptions {
        javaParameters = true
        freeCompilerArgs.addAll("-Xjsr305=strict", "-Xjvm-default=all")
    }
}

dependencies {
    api(libs.jimmer.core)
    // The consumer compiles these annotations as part of its APT-generated model.
    api(libs.jackson.annotations)
    implementation(libs.slf4j.api)
    implementation(libs.kotlin.stdlib)
    implementation(libs.jetbrains.annotations)
    antlr(libs.antlr.tool)

    // Only the string-based FetcherCompiler needs ANTLR at runtime.
    compileOnly(libs.antlr.runtime)
    compileOnly(libs.jackson2.databind)
    compileOnly(libs.jackson3.databind)

    testImplementation(project(":jimmer-reactive-sql-test:jimmer-reactive-sql-test-model"))
    testFixturesImplementation(platform(libs.junit.bom))
    testFixturesImplementation(libs.junit.jupiter)
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
    testImplementation(libs.antlr.runtime)
    testImplementation(libs.bundles.jackson)
    // Generated test-model drafts use the validation exception type at runtime.
    testRuntimeOnly(libs.javax.validation.api)
}

// Keep the grammar generator off the library's public classpath.
configurations.api {
    setExtendsFrom(extendsFrom.filter { it.name != AntlrPlugin.ANTLR_CONFIGURATION_NAME })
}

tasks.compileKotlin {
    dependsOn(tasks.generateGrammarSource)
}

tasks.test {
    maxHeapSize = "2g"
    maxParallelForks = (Runtime.getRuntime().availableProcessors() / 2).coerceIn(1, 4)
}
