plugins {
    java
    alias(libs.plugins.quarkus.application)
}

val requireMySql = providers.gradleProperty("requireMySql").isPresent
val requireMariaDb = providers.gradleProperty("requireMariaDb").isPresent
val requireSqlServer = providers.gradleProperty("requireSqlServer").isPresent

dependencies {
    implementation(enforcedPlatform(libs.quarkus.bom))
    implementation(project(":quarkus-jimmer-reactive:runtime"))
    implementation(libs.quarkus.reactive.pg.client)
    annotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }

    if (requireMySql || requireMariaDb) {
        testImplementation(libs.quarkus.reactive.mysql.client)
    }
    if (requireSqlServer) {
        testImplementation(libs.quarkus.reactive.mssql.client)
    }
    testImplementation(libs.quarkus.junit)
    testImplementation(libs.quarkus.reactive.transactions)
    testImplementation(project(":jimmer-reactive-vertx"))
    testImplementation(libs.jackson3.databind)
    testImplementation(libs.jackson2.databind)
    testImplementation(testFixtures(project(":jimmer-reactive-sql")))
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.test {
    if (requireMySql || requireMariaDb || requireSqlServer) {
        outputs.upToDateWhen { false }
        outputs.doNotCacheIf("Uses live databases") { true }
    }
    if (!requireMySql) exclude("**/MySqlDataSourceTest*.class")
    if (!requireMariaDb) exclude("**/MariaDbDataSourceTest*.class")
    if (!requireSqlServer) exclude("**/SqlServerDataSourceTest*.class")
    systemProperty("java.util.logging.manager", "org.jboss.logmanager.LogManager")
}
