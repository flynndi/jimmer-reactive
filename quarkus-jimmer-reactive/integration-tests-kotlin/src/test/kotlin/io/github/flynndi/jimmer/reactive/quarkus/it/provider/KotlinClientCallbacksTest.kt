package io.github.flynndi.jimmer.reactive.quarkus.it.provider

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKCustomizer
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKInitializer
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer
import io.github.flynndi.jimmer.reactive.runtime.ReactiveInitializer
import io.quarkus.reactive.datasource.ReactiveDataSource
import io.quarkus.test.junit.QuarkusTest
import io.quarkus.test.junit.QuarkusTestProfile
import io.quarkus.test.junit.TestProfile
import jakarta.enterprise.inject.Instance
import jakarta.enterprise.inject.Produces
import jakarta.inject.Inject
import jakarta.inject.Singleton
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

@QuarkusTest
@TestProfile(KotlinClientCallbacksTest.Callbacks::class)
class KotlinClientCallbacksTest {
    class Trace {
        val events = mutableListOf<String>()
        lateinit var initialized: MutinyKSqlClient
    }

    class Callbacks : QuarkusTestProfile {
        @Produces @Singleton fun trace() = Trace()

        @Produces
        @ReactiveDataSource("inventory")
        fun customize(trace: Trace) = MutinyKCustomizer { builder ->
            trace.events += "customize"
            builder.setDefaultBatchSize(23)
        }

        @Produces
        @ReactiveDataSource("inventory")
        fun initialize(trace: Trace) = MutinyKInitializer { client ->
            trace.events += "initialize"
            trace.initialized = client
        }

        @Produces fun javaCustomizer(): ReactiveCustomizer = error("Java customizer selected in Kotlin mode")

        @Produces fun javaInitializer(): ReactiveInitializer = error("Java initializer selected in Kotlin mode")
    }

    @Inject lateinit var trace: Trace
    @Inject lateinit var defaults: MutinyKSqlClient
    @Inject @ReactiveDataSource("inventory") lateinit var java: ReactiveJSqlClient
    @Inject @ReactiveDataSource("inventory") lateinit var clients: Instance<MutinyKSqlClient>
    @Inject @ReactiveDataSource("inventory") lateinit var coroutine: Instance<ReactiveKSqlClient>

    @Test
    fun customizesTheSharedBuilderAndInitializesTheInjectedClientOnce() {
        assertEquals(23, (java as ReactiveJSqlClientImplementor).defaultBatchSize)
        assertSame(java.caches, coroutine.get().caches)
        assertEquals(listOf("customize"), trace.events)
        val client = clients.get()
        assertSame(client, clients.get())
        assertSame(client, trace.initialized)
        assertNotSame(defaults, client)
        assertEquals(listOf("customize", "initialize"), trace.events)
    }
}
