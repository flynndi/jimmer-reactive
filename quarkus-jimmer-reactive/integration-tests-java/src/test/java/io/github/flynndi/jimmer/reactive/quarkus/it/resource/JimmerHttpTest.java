package io.github.flynndi.jimmer.reactive.quarkus.it.resource;

import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.AbstractJimmerHttpTest;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;

@QuarkusTest
@TestProfile(AbstractJimmerHttpTest.Example.class)
public class JimmerHttpTest extends AbstractJimmerHttpTest {
}
