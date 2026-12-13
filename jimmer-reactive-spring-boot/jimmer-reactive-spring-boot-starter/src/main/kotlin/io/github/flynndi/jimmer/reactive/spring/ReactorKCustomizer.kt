package io.github.flynndi.jimmer.reactive.spring

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient

/** Customize the shared builder before constructing a Kotlin client. */
fun interface ReactorKCustomizer {
    fun customize(builder: ReactiveJSqlClient.Builder)
}
