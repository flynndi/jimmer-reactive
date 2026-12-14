plugins {
    `java-library`
}

// Resolve the same test suite with exactly one database driver.
val mysqlTestRuntimeClasspath by configurations.creating {
    isCanBeConsumed = false
    extendsFrom(configurations.testRuntimeClasspath.get())
    attributes { attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage.JAVA_RUNTIME)) }
    exclude(group = "org.postgresql", module = "r2dbc-postgresql")
}

dependencies {
    api(project(":jimmer-reactive-sql"))
    api(libs.r2dbc.spi)
    api(libs.reactor.core)
    compileOnly(libs.r2dbc.postgresql)

    testImplementation(project(":jimmer-reactive-sql-test:jimmer-reactive-sql-test-model"))
    testImplementation(testFixtures(project(":jimmer-reactive-sql")))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
    testRuntimeOnly(libs.r2dbc.postgresql)
    mysqlTestRuntimeClasspath(libs.r2dbc.mysql)
    testRuntimeOnly(libs.jackson3.databind)
}

tasks.test {
    useJUnitPlatform { excludeTags("mysql") }
}

tasks.named<Test>("mysqlTest") {
    classpath = sourceSets.test.get().output + sourceSets.main.get().output + mysqlTestRuntimeClasspath
}
