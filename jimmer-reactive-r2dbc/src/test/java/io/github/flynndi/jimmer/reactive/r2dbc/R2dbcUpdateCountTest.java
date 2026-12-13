package io.github.flynndi.jimmer.reactive.r2dbc;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class R2dbcUpdateCountTest {

    @Test
    void rejectsOverflowInOneResultOrAcrossResults() {
        assertEquals(Integer.MAX_VALUE, R2dbcReactiveConnection.addCount(1, Integer.MAX_VALUE - 1L));
        assertThrows(ArithmeticException.class, () -> R2dbcReactiveConnection.addCount(0, Integer.MAX_VALUE + 1L));
        assertThrows(ArithmeticException.class, () -> R2dbcReactiveConnection.addCount(Integer.MAX_VALUE, 1L));
    }
}
