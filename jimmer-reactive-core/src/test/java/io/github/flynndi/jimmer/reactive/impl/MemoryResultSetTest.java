package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class MemoryResultSetTest {

    @Test
    void distinguishesNullFromZeroAndUsesOneBasedIndices() throws SQLException {
        Object[] values = {0, null, 0L, "Jimmer"};
        var result = new ReactiveResultSet(List.of(index -> values[index]));
        try (var rows = MemoryResultSet.open(result)) {
            assertTrue(rows.next());
            assertEquals(0, rows.getInt(1));
            assertFalse(rows.wasNull());
            assertEquals(0, rows.getInt(2));
            assertTrue(rows.wasNull());
            assertEquals(0L, rows.getLong(2));
            assertTrue(rows.wasNull());
            assertEquals(0L, rows.getLong(3));
            assertFalse(rows.wasNull());
            assertNull(rows.getString(2));
            assertTrue(rows.wasNull());
            assertEquals("Jimmer", rows.getString(4));
            assertFalse(rows.wasNull());
            assertFalse(rows.next());
        }
    }

    @Test
    void rejectsUnsupportedReadsBeforeAccessingAnyColumn() throws SQLException {
        var result = new ReactiveResultSet(List.of(index -> fail("Unexpected column access")));
        try (var rows = MemoryResultSet.open(result)) {
            assertTrue(rows.next());
            assertThrows(IllegalStateException.class, () -> rows.getInt(0));
            assertThrows(UnsupportedOperationException.class, () -> rows.getString("name"));
            assertThrows(UnsupportedOperationException.class, () -> rows.getDouble(1));
        }
    }
}
