plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.ksp)
    alias(libs.plugins.spring.boot)
    alias(libs.plugins.graalvm.native) apply false
}

// The JVM HTTP contract does not need Boot's native test infrastructure.
if (providers.gradleProperty("native").isPresent) {
    apply(plugin = "org.graalvm.buildtools.native")
    // Netty's ResourceLeakDetector looks up exclusions with getDeclaredMethods().
    sourceSets.main { resources.srcDir("../jimmer-reactive-spring-boot-starter-integration-tests-java/src/native/resources") }
}

dependencies {
    compileOnly(enforcedPlatform(libs.kotlin.bom))
    implementation(project(":jimmer-reactive-spring-boot-starter"))
    implementation(project(":jimmer-reactive-sql-kotlin"))
    implementation(libs.spring.boot.starter.webflux)
    implementation(libs.kotlin.reflect)
    implementation(libs.kotlinx.coroutines.reactor)
    runtimeOnly(libs.r2dbc.postgresql)
    ksp(libs.jimmer.ksp)

    testImplementation(testFixtures(project(":jimmer-reactive-spring-boot-starter")))
    testImplementation(libs.spring.test)
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
}

// Run the same HTTP contract against this application's KSP model, without loading the Java model.
sourceSets.test {
    java.srcDir("../jimmer-reactive-spring-boot-starter-integration-tests-java/src/test/java")
}
