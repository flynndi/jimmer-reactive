plugins {
    `java-library`
}

dependencies {
    api(project(":jimmer-reactive-sql"))
    api(libs.r2dbc.spi)
    implementation(libs.reactor.core)
}
