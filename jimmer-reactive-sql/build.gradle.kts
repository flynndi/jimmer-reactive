plugins {
    `java-library`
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
    implementation(libs.slf4j.api)
    implementation(libs.kotlin.stdlib)
    implementation(libs.jetbrains.annotations)
    antlr(libs.antlr.tool)

    // Only the string-based FetcherCompiler needs ANTLR at runtime.
    compileOnly(libs.antlr.runtime)
    compileOnly(libs.jackson2.databind)
    compileOnly(libs.jackson3.databind)
    compileOnly(libs.h2)
    compileOnly(libs.postgresql)
    compileOnly(libs.caffeine)

    testImplementation(project(":jimmer-reactive-sql-test:jimmer-reactive-sql-test-model"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
    testImplementation(libs.antlr.runtime)
    testImplementation(libs.bundles.jackson)
    // Tuple2 through Tuple9 are Kotlin classes serialized by the JSON assertions.
    testRuntimeOnly(libs.jackson3.module.kotlin)
    testRuntimeOnly(libs.jackson2.datatype.jsr310)
    testImplementation(libs.caffeine)
    testImplementation(libs.h2)
    testImplementation(libs.mysql.connector.java)
    testImplementation(libs.postgresql)
    testImplementation(libs.sqlite)
    testImplementation(libs.sqlserver)
    testImplementation(libs.javax.validation.api)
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
