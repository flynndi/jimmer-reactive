plugins {
    `java-library`
    alias(libs.plugins.kotlin.jvm)
}

dependencies {
    api(project(":jimmer-reactive-sql"))
    api(libs.jimmer.sql.kotlin) {
        exclude(group = "org.babyfish.jimmer", module = "jimmer-sql")
    }
    implementation(libs.kotlinx.coroutines.core)
}
