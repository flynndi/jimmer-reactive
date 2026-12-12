package io.github.flynndi.jimmer.reactive.quarkus

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient

/** Customize the shared builder before constructing a Kotlin-mode data source. */
fun interface MutinyKCustomizer {
    fun customize(builder: ReactiveJSqlClient.Builder)
}
