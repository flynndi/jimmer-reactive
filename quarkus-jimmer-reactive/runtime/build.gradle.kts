plugins {
    `java-library`
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.quarkus.extension)
}

quarkusExtension {
    val deployment = project(":quarkus-jimmer-reactive:deployment")
    deploymentArtifact.set("${deployment.group}:${deployment.name}:${deployment.version}")
}

dependencies {
    api(platform(libs.quarkus.bom))
    api(project(":jimmer-reactive-sql"))
    api(libs.mutiny)
    compileOnly(project(":jimmer-reactive-sql-kotlin"))
    compileOnly(libs.jackson3.databind)
    compileOnly(libs.jackson2.databind)
    implementation(project(":jimmer-reactive-vertx"))
    implementation(libs.quarkus.reactive.datasource)
    implementation(libs.quarkus.reactive.transactions)
}
