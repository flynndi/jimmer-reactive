package io.github.flynndi.jimmer.reactive.quarkus.it.resource

import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.AbstractJimmerHttpTest
import io.quarkus.test.junit.QuarkusTest
import io.quarkus.test.junit.TestProfile
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

@QuarkusTest @TestProfile(AbstractJimmerHttpTest.Example::class) class JimmerHttpTest : AbstractKotlinHttpTest()

abstract class AbstractKotlinHttpTest : AbstractJimmerHttpTest() {
    @Test
    fun coroutineAndMutinyShareTheNamedPoolAndRoleFilter() {
        assertEquals(get("/roles")[0], get("/roles/1"))
        assertStatus(404, "/roles/2")
        assertStatus(404, "/roles/3")
    }
}
