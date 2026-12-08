package io.github.flynndi.jimmer.reactive.impl;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class DeferredJsonCodecTest {

    @Test
    void customizationAndRepeatedAccessWithoutDatabind() {
        var codec = new DeferredJsonCodec().withCustomizations();
        var failure = assertThrows(IllegalStateException.class, codec::writer);
        assertTrue(failure.getMessage().contains("Jackson Databind"));
        assertThrows(IllegalStateException.class, () -> codec.readerFor(String.class));
    }
}
