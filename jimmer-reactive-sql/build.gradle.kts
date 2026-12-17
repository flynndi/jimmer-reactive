import org.jetbrains.kotlin.gradle.dsl.JvmDefaultMode

plugins {
    `java-library`
    `java-test-fixtures`
    alias(libs.plugins.kotlin.jvm)
    antlr
}

kotlin {
    compilerOptions {
        javaParameters = true
        jvmDefault.set(JvmDefaultMode.NO_COMPATIBILITY)
        freeCompilerArgs.add("-Xjsr305=strict")
    }
}

dependencies {
    api(libs.jimmer.core)
    // The consumer compiles these annotations as part of its APT-generated model.
    api(libs.jackson.annotations)
    implementation(libs.slf4j.api)
    implementation(libs.kotlin.stdlib)
    antlr(libs.antlr.tool)

    // Only the string-based FetcherCompiler needs ANTLR at runtime.
    compileOnly(libs.antlr.runtime)
    compileOnly(libs.jetbrains.annotations)
    compileOnly(libs.jackson2.databind)
    compileOnly(libs.jackson3.databind)

    testAnnotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }
    testFixturesAnnotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }
    testFixturesAnnotationProcessor(files("src/testFixtures/dto"))
    testFixturesCompileOnly(libs.jackson3.databind)
    testFixturesImplementation(platform(libs.junit.bom))
    testFixturesImplementation(libs.junit.jupiter.api)
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
    testImplementation(libs.bundles.jackson.databind)
}

// Shared fixtures must not register their entities in applications that scan the classpath.
tasks.compileTestFixturesJava {
    options.compilerArgs.add("-Ajimmer.buddy.ignoreResourceGeneration=true")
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
