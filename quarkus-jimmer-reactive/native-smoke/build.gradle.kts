plugins {
    java
    alias(libs.plugins.quarkus.application)
}

val kind = providers.gradleProperty("smokeDbKind").getOrElse("postgresql")

val (client, driver) =
    when (kind) {
        "postgresql" -> libs.quarkus.reactive.pg.client to libs.vertx.pg.client
        "mysql",
        "mariadb" -> libs.quarkus.reactive.mysql.client to libs.vertx.mysql.client
        "mssql" -> libs.quarkus.reactive.mssql.client to libs.vertx.mssql.client
        "oracle" -> libs.quarkus.reactive.oracle.client to libs.vertx.oracle.client
        else -> error("Unsupported native-smoke db-kind: $kind")
    }

quarkus { quarkusBuildProperties.put("quarkus.datasource.db-kind", kind) }

dependencies {
    implementation(enforcedPlatform(libs.quarkus.bom))
    implementation(project(":quarkus-jimmer-reactive:runtime"))
    implementation(testFixtures(project(":quarkus-jimmer-reactive:runtime")))
    // Quarkus provides ojdbc17 for the Oracle client.
    implementation(client) { exclude(group = "com.oracle.database.jdbc", module = "ojdbc11") }
}

checkDatabaseClasspath(configurations.runtimeClasspath.get(), driver.get())
