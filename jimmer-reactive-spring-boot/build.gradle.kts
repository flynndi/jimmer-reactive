plugins {
    alias(libs.plugins.spring.boot) apply false
    alias(libs.plugins.graalvm.native) apply false
}

val starter = project("jimmer-reactive-spring-boot-starter")
val javaApp = project("integration-tests-java")
val kotlinApp = project("integration-tests-kotlin")
val sharedSources = javaApp.layout.projectDirectory.dir("src")
val nativeBuild = providers.gradleProperty("native").isPresent

configure(listOf(javaApp, kotlinApp)) {
    plugins.withId("java") {
        apply(plugin = "org.springframework.boot")
        if (nativeBuild) {
            apply(plugin = "org.graalvm.buildtools.native")
        }

        extensions.configure<SourceSetContainer> {
            if (project == kotlinApp) {
                // Compile the HTTP test against the Kotlin application and its KSP model.
                named("test") { java.srcDir(sharedSources.dir("test/java")) }
            }
            if (nativeBuild) {
                // Netty's ResourceLeakDetector looks up exclusions with getDeclaredMethods().
                named("main") { resources.srcDir(sharedSources.dir("native/resources")) }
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
