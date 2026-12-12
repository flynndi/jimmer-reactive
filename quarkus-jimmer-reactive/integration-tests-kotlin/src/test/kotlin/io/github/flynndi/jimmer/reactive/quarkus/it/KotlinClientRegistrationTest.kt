package io.github.flynndi.jimmer.reactive.quarkus.it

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
        override fun getConfigOverrides() = mapOf(
            "quarkus.datasource.reactive" to "false",
            "quarkus.datasource.devservices.enabled" to "false",
            "quarkus.datasource.\"paused\".db-kind" to "postgresql",
            "quarkus.datasource.\"paused\".reactive.url" to "\${quarkus.datasource.\"inventory\".reactive.url}",
            "quarkus.jimmer-reactive.\"paused\".active" to "false",
            "quarkus.datasource.\"offline\".db-kind" to "postgresql",
            "quarkus.datasource.\"offline\".devservices.enabled" to "false",
            "quarkus.datasource.\"offline\".active" to "false"
        )
    }

    @Inject lateinit var defaultClient: Instance<MutinyKSqlClient>
    @Inject @ReactiveDataSource("inventory") lateinit var inventory: InjectableInstance<MutinyKSqlClient>
    @Inject @ReactiveDataSource("paused") lateinit var paused: InjectableInstance<MutinyKSqlClient>
    @Inject @ReactiveDataSource("offline") lateinit var offline: InjectableInstance<MutinyKSqlClient>

    @Test
    fun followsEachNamedPoolsActivationWithoutADefaultPool() {
        assertTrue(defaultClient.isUnsatisfied)
        assertTrue(inventory.handle.bean.isActive)
        assertNotNull(inventory.get())
        assertTrue(paused.handle.bean.checkActive().inactiveReason().contains("quarkus.jimmer-reactive.\"paused\".active"))
        assertThrows(InactiveBeanException::class.java) { paused.get() }
        assertThrows(InactiveBeanException::class.java) { offline.get() }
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

    @Test
    fun kotlinClassesOnTheClasspathDoNotEnableKotlinClients() {
        assertTrue(javaClient.isResolvable)
        assertTrue(kotlinClient.isUnsatisfied)
        assertTrue(inventory.isUnsatisfied)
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

    @Test
    fun disabledExtensionRegistersNeitherClient() {
        assertTrue(javaClient.isUnsatisfied)
        assertTrue(kotlinClient.isUnsatisfied)
    }
}
