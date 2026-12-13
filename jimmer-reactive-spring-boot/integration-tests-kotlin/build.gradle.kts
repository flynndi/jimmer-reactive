plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.ksp)
}

dependencies {
    compileOnly(enforcedPlatform(libs.kotlin.bom))
    implementation(project(":jimmer-reactive-sql-kotlin"))
    implementation(libs.kotlin.reflect)
    implementation(libs.kotlinx.coroutines.reactor)
    ksp(libs.jimmer.ksp)
}
