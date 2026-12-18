package io.github.flynndi.jimmer.reactive.quarkus.it.config

import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.quarkus.arc.InactiveBeanException
import io.quarkus.arc.InjectableInstance
import io.quarkus.reactive.datasource.ReactiveDataSource
import io.quarkus.test.junit.QuarkusTest
import io.quarkus.test.junit.QuarkusTestProfile
import io.quarkus.test.junit.TestProfile
import jakarta.enterprise.inject.Instance
import jakarta.inject.Inject
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

@QuarkusTest
@TestProfile(KotlinClientRegistrationTest.NamedOnly::class)
class KotlinClientRegistrationTest {
    class NamedOnly : QuarkusTestProfile {
        override fun getConfigOverrides() =
            mapOf(
                "quarkus.datasource.<default>.reactive" to "false",
                "quarkus.datasource.<default>.devservices.enabled" to "false",
                "quarkus.datasource.\"paused\".db-kind" to "postgresql",
                "quarkus.datasource.\"paused\".reactive.url" to "\${quarkus.datasource.\"inventory\".reactive.url}",
                "quarkus.jimmer-reactive.\"paused\".active" to "false",
                "quarkus.datasource.\"offline\".db-kind" to "postgresql",
                "quarkus.datasource.\"offline\".devservices.enabled" to "false",
                "quarkus.datasource.\"offline\".active" to "false",
            )
    }

    @Inject lateinit var defaultClient: Instance<MutinyKSqlClient>
    @Inject @ReactiveDataSource("inventory") lateinit var inventory: InjectableInstance<MutinyKSqlClient>
    @Inject @ReactiveDataSource("paused") lateinit var paused: InjectableInstance<MutinyKSqlClient>
    @Inject @ReactiveDataSource("offline") lateinit var offline: InjectableInstance<MutinyKSqlClient>
    @Inject lateinit var coroutineClient: Instance<ReactiveKSqlClient>
    @Inject @ReactiveDataSource("inventory") lateinit var inventoryCoroutine: InjectableInstance<ReactiveKSqlClient>
    @Inject @ReactiveDataSource("paused") lateinit var pausedCoroutine: InjectableInstance<ReactiveKSqlClient>
    @Inject @ReactiveDataSource("offline") lateinit var offlineCoroutine: InjectableInstance<ReactiveKSqlClient>

    @Test
    fun followsEachNamedPoolsActivationWithoutADefaultPool() {
        assertTrue(defaultClient.isUnsatisfied)
        assertTrue(inventory.handle.bean.isActive)
        assertNotNull(inventory.get())
        assertTrue(paused.handle.bean.checkActive().inactiveReason().contains("quarkus.jimmer-reactive.\"paused\".active"))
        assertThrows(InactiveBeanException::class.java) { paused.get() }
        assertThrows(InactiveBeanException::class.java) { offline.get() }
        assertTrue(coroutineClient.isUnsatisfied)
        assertSame(inventory.get().caches, inventoryCoroutine.get().caches)
        assertThrows(InactiveBeanException::class.java) { pausedCoroutine.get() }
        assertThrows(InactiveBeanException::class.java) { offlineCoroutine.get() }
    }
}

@QuarkusTest
@TestProfile(JavaLanguageTest.JavaMode::class)
class JavaLanguageTest {
    class JavaMode : QuarkusTestProfile {
        override fun getConfigOverrides() = mapOf("quarkus.jimmer-reactive.language" to "java")
    }

    @Inject lateinit var javaClient: Instance<MutinyJSqlClient>
    @Inject lateinit var kotlinClient: Instance<MutinyKSqlClient>
    @Inject @ReactiveDataSource("inventory") lateinit var inventory: Instance<MutinyKSqlClient>
    @Inject lateinit var coroutineClient: Instance<ReactiveKSqlClient>
    @Inject @ReactiveDataSource("inventory") lateinit var inventoryCoroutine: Instance<ReactiveKSqlClient>

    @Test
    fun kotlinClassesOnTheClasspathDoNotEnableKotlinClients() {
        assertTrue(javaClient.isResolvable)
        assertTrue(kotlinClient.isUnsatisfied)
        assertTrue(inventory.isUnsatisfied)
        assertTrue(coroutineClient.isUnsatisfied)
        assertTrue(inventoryCoroutine.isUnsatisfied)
    }
}

@QuarkusTest
@TestProfile(DisabledKotlinExtensionTest.Disabled::class)
class DisabledKotlinExtensionTest {
    class Disabled : QuarkusTestProfile {
        override fun getConfigOverrides() = mapOf("quarkus.jimmer-reactive.enabled" to "false")
    }

    @Inject lateinit var javaClient: Instance<MutinyJSqlClient>
    @Inject lateinit var kotlinClient: Instance<MutinyKSqlClient>
    @Inject lateinit var coroutineClient: Instance<ReactiveKSqlClient>

    @Test
    fun disabledExtensionRegistersNoClients() {
        assertTrue(javaClient.isUnsatisfied)
        assertTrue(kotlinClient.isUnsatisfied)
        assertTrue(coroutineClient.isUnsatisfied)
    }
}
