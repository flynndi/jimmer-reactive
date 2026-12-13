package io.github.flynndi.jimmer.reactive.impl;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;

class MemoryResultSetTest {

    @Test
    void distinguishesNullFromZeroAndUsesOneBasedIndices() throws SQLException {
        Object[] values = { 0, null, 0L, "Jimmer", false, true };
        var result = new ReactiveResultSet(List.of(index -> values[index]));
        try (var rows = MemoryResultSet.open(result, ZoneOffset.UTC)) {
            assertTrue(rows.next());
            assertEquals(0, rows.getInt(1));
            assertFalse(rows.wasNull());
            assertEquals(0, rows.getInt(2));
            assertTrue(rows.wasNull());
            assertEquals(0L, rows.getLong(2));
            assertTrue(rows.wasNull());
            assertEquals(0L, rows.getLong(3));
            assertFalse(rows.wasNull());
            assertFalse(rows.getBoolean(2));
            assertTrue(rows.wasNull());
            assertFalse(rows.getBoolean(5));
            assertFalse(rows.wasNull());
            assertTrue(rows.getBoolean(6));
            assertThrows(SQLException.class, () -> rows.getBoolean(4));
            assertNull(rows.getString(2));
            assertTrue(rows.wasNull());
            assertEquals("Jimmer", rows.getString(4));
            assertFalse(rows.wasNull());
            assertFalse(rows.next());
        }
    }

    @Test
    void readsObjectsByIndexAndTypeFromTheCurrentRow() throws SQLException {
        UUID id = UUID.randomUUID();
        var values = new Object[] { id, null };
        var result = new ReactiveResultSet(List.of(index -> values[index]));
        try (var rows = MemoryResultSet.open(result, ZoneOffset.UTC)) {
            assertFalse(Proxy.isProxyClass(rows.getClass()));
            assertThrows(IllegalStateException.class, () -> rows.getObject(1));
            assertTrue(rows.next());
            assertSame(id, rows.getObject(1));
            assertSame(id, rows.getObject(1, UUID.class));
            assertFalse(rows.wasNull());
            assertNull(rows.getObject(2, UUID.class));
            assertTrue(rows.wasNull());
            assertThrows(SQLException.class, () -> rows.getObject(1, String.class));
            assertFalse(rows.next());
            assertThrows(IllegalStateException.class, () -> rows.getObject(1));
        }
    }

    @Test
    void timestampsUseTheClientZoneOnlyForLocalDriverValues() throws SQLException {
        var local = LocalDateTime.parse("2026-11-20T15:00:00.123456");
        var offset = OffsetDateTime.of(local, ZoneOffset.ofHours(-4));
        var zone = ZoneId.of("Asia/Tokyo");
        var values = new Object[] { local, offset, null };
        try (var rows = MemoryResultSet.open(new ReactiveResultSet(List.of(index -> values[index])), zone)) {
            assertTrue(rows.next());
            assertEquals(local.atZone(zone).toInstant(), rows.getTimestamp(1).toInstant());
            assertEquals(offset.toInstant(), rows.getTimestamp(2).toInstant());
            assertFalse(rows.wasNull());
            assertNull(rows.getTimestamp(3));
            assertTrue(rows.wasNull());
        }
    }

    @Test
    void rejectsUnsupportedReadsBeforeAccessingAnyColumn() throws SQLException {
        var result = new ReactiveResultSet(List.of(index -> fail("Unexpected column access")));
        try (var rows = MemoryResultSet.open(result, ZoneOffset.UTC)) {
            assertTrue(rows.next());
            assertThrows(IllegalStateException.class, () -> rows.getInt(0));
            assertThrows(UnsupportedOperationException.class, () -> rows.getString("name"));
            assertThrows(UnsupportedOperationException.class, () -> rows.getDouble("price"));
            assertThrows(UnsupportedOperationException.class, () -> rows.getObject(1, Map.of()));
            assertThrows(UnsupportedOperationException.class, () -> rows.getObject("id", UUID.class));
        }
    }
}
