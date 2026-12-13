plugins {
    alias(libs.plugins.spring.boot) apply false
    alias(libs.plugins.graalvm.native) apply false
}

val starter = project("jimmer-reactive-spring-boot-starter")
val httpTests = layout.projectDirectory.dir("src/test/java")
val nativeResources = layout.projectDirectory.dir("src/native/resources")
val nativeBuild = providers.gradleProperty("native").isPresent

// Each application compiles the same HTTP contract against its own APT or KSP model.
configure(listOf(project("integration-tests-java"), project("integration-tests-kotlin"))) {
    plugins.withId("java") {
        apply(plugin = "org.springframework.boot")
        if (nativeBuild) {
            apply(plugin = "org.graalvm.buildtools.native")
        }

        extensions.configure<SourceSetContainer> {
            named("test") { java.srcDir(httpTests) }
            if (nativeBuild) {
                // Netty's ResourceLeakDetector looks up exclusions with getDeclaredMethods().
                named("main") { resources.srcDir(nativeResources) }
            }
        }

        dependencies {
            add("implementation", starter)
            add("implementation", libs.spring.boot.starter.webflux)
            add("runtimeOnly", libs.r2dbc.postgresql)
            add("testImplementation", testFixtures(starter))
            add("testImplementation", libs.spring.test)
            add("testImplementation", libs.junit.jupiter)
            add("testRuntimeOnly", libs.junit.platform.launcher)
        }
    }
}
