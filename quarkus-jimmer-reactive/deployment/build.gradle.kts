plugins {
    `java-library`
}

dependencies {
    implementation(platform(libs.quarkus.bom))
    api(project(":quarkus-jimmer-reactive:runtime"))
    compileOnly(project(":jimmer-reactive-sql-kotlin"))
    implementation(libs.quarkus.reactive.datasource.deployment)
    implementation(libs.quarkus.reactive.transactions.deployment)

    testImplementation(libs.quarkus.junit.internal)
}

// Build processors are package-private. Include them in the deployment documentation.
tasks.javadoc {
    (options as StandardJavadocDocletOptions).memberLevel = JavadocMemberLevel.PACKAGE
}

tasks.test {
    systemProperty("java.util.logging.manager", "org.jboss.logmanager.LogManager")
}
