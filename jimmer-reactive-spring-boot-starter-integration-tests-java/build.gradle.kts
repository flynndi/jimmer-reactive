plugins {
    java
    alias(libs.plugins.spring.boot)
    alias(libs.plugins.graalvm.native) apply false
}

// The JVM HTTP contract does not need Boot's native test infrastructure.
if (providers.gradleProperty("native").isPresent) {
    apply(plugin = "org.graalvm.buildtools.native")
    // Netty's ResourceLeakDetector looks up exclusions with getDeclaredMethods().
    sourceSets.main { resources.srcDir("src/native/resources") }
}

dependencies {
    implementation(project(":jimmer-reactive-spring-boot-starter"))
    implementation(libs.spring.boot.starter.webflux)
    runtimeOnly(libs.r2dbc.postgresql)
    annotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }

    testImplementation(testFixtures(project(":jimmer-reactive-spring-boot-starter")))
    testImplementation(libs.spring.test)
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
}
