package io.github.flynndi.jimmer.reactive.quarkus

/** Runs once on creation of the managed Kotlin client. Do not block during initialization. */
fun interface MutinyKInitializer {
    fun initialize(client: MutinyKSqlClient)
}
