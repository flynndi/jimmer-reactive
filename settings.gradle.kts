pluginManagement {
    repositories {
        mavenCentral()
        gradlePluginPortal()
    }
}

dependencyResolutionManagement {
    repositories {
        mavenCentral()
    }
}

rootProject.name = "jimmer-reactive"

include(
    "jimmer-reactive-sql",
    "jimmer-reactive-sql-kotlin",
    "jimmer-reactive-vertx",
    "jimmer-reactive-r2dbc",
    "jimmer-reactive-spring-boot-starter",
    "jimmer-reactive-spring-boot-starter-test-kotlin",
    "jimmer-reactive-spring-boot-starter-integration-tests-java",
    "jimmer-reactive-spring-boot-starter-integration-tests-kotlin",
    "jimmer-reactive-sql-test:jimmer-reactive-sql-test-model-base",
    "jimmer-reactive-sql-test:jimmer-reactive-sql-test-model",
    "jimmer-reactive-sql-test:jimmer-reactive-sql-test-kotlin",
    "quarkus-jimmer-reactive:deployment",
    "quarkus-jimmer-reactive:runtime",
    "quarkus-jimmer-reactive:integration-tests-java",
    "quarkus-jimmer-reactive:integration-tests-kotlin"
)
