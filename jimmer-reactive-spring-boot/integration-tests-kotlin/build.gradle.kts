plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.ksp)
}

dependencies {
    implementation(project(":jimmer-reactive-sql-kotlin"))
    implementation(libs.kotlinx.coroutines.reactor)
    ksp(libs.jimmer.ksp)
}
