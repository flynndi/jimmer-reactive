package io.github.flynndi.jimmer.reactive.spring

/** Runs once on creation of the managed Kotlin client. Do not block during initialization. */
fun interface ReactorKInitializer {
    fun initialize(client: ReactorKSqlClient)
}
