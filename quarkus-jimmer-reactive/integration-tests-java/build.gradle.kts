plugins {
    java
    alias(libs.plugins.quarkus.application)
}

quarkusDatabaseTests("postgres", "postgresMysql", "mysqlMariadb", "sqlserver", "oracle")

configurations.testAnnotationProcessor { extendsFrom(configurations.annotationProcessor.get()) }

dependencies {
    implementation(enforcedPlatform(libs.quarkus.bom))
    implementation(project(":quarkus-jimmer-reactive:runtime"))
    implementation(libs.quarkus.config.yaml)
    implementation(libs.quarkus.jdbc.h2)
    implementation(libs.quarkus.reactive.datasource)
    implementation(libs.quarkus.rest.jackson)
    implementation(libs.vertx.jdbc.client) { exclude(group = "com.oracle.database.jdbc", module = "ojdbc11") }
    annotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }

    testImplementation(testFixtures(project(":quarkus-jimmer-reactive:runtime")))
    testImplementation(project(":jimmer-reactive-vertx"))
    testImplementation(libs.quarkus.junit)
    testImplementation(libs.quarkus.reactive.pg.client)
    testImplementation(libs.quarkus.reactive.transactions)
    testImplementation(libs.jackson3.databind)
    testImplementation(libs.jackson2.databind)
    testRuntimeOnly(libs.junit.platform.launcher)
}
