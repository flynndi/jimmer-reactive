// KSP uses Kotlin 2.1. Compile against matching metadata and leave runtime versions to Quarkus.
val kotlinVersion = libs.versions.kotlin.get()

subprojects {
    plugins.withId("org.jetbrains.kotlin.jvm") {
        configurations
            .matching { it.name == "compileClasspath" || it.name == "testCompileClasspath" }
            .configureEach {
                resolutionStrategy.force(
                    "org.jetbrains.kotlin:kotlin-stdlib:$kotlinVersion",
                    "org.jetbrains.kotlin:kotlin-reflect:$kotlinVersion",
                )
            }
    }
}
