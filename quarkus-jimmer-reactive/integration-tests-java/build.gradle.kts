plugins {
    java
    alias(libs.plugins.quarkus.application)
}

// The command-line smoke application includes only the driver for its configured data source.
val smoke = providers.systemProperty("quarkus.package.main-class").orNull == "native-smoke"
val kind = if (smoke) providers.systemProperty("quarkus.datasource.db-kind").orElse("postgresql").get() else "postgresql"

quarkusDatabaseTests("postgres", "postgresMysql", "mysqlMariadb", "sqlserver", "oracle")

dependencies {
    implementation(enforcedPlatform(libs.quarkus.bom))
    implementation(project(":quarkus-jimmer-reactive:runtime"))
    when (kind) {
        "postgresql" -> implementation(libs.quarkus.reactive.pg.client)
        "mysql",
        "mariadb" -> implementation(libs.quarkus.reactive.mysql.client)
        "mssql" -> implementation(libs.quarkus.reactive.mssql.client)
        "oracle" ->
            implementation(libs.quarkus.reactive.oracle.client) {
                exclude(group = "com.oracle.database.jdbc", module = "ojdbc11")
            }
        else -> error("Unsupported native-smoke db-kind: $kind")
    }
    annotationProcessor(libs.jimmer.apt) {
        exclude(group = "org.springframework", module = "spring-core")
    }

    testImplementation(libs.quarkus.junit)
    testImplementation(libs.quarkus.reactive.transactions)
    testImplementation(project(":jimmer-reactive-vertx"))
    testImplementation(libs.jackson3.databind)
    testImplementation(libs.jackson2.databind)
    testRuntimeOnly(libs.junit.platform.launcher)
}
