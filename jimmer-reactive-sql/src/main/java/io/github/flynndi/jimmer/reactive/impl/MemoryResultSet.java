package io.github.flynndi.jimmer.reactive.impl;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.Iterator;

import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;

/** A cursor over already materialized rows for Jimmer's index-based readers. */
final class MemoryResultSet extends AbstractResultSet {

    private final Iterator<ReactiveResultSet.Row> rows;
    private final ZoneId zoneId;
    private ReactiveResultSet.@Nullable Row current;
    private boolean wasNull;

    private MemoryResultSet(ReactiveResultSet result, ZoneId zoneId) {
        rows = result.rows().iterator();
        this.zoneId = zoneId;
    }

    static ResultSet open(ReactiveResultSet result, ZoneId zoneId) {
        return new MemoryResultSet(result, zoneId);
    }

    @Override
    public boolean next() {
        current = rows.hasNext() ? rows.next() : null;
        return current != null;
    }

    @Override
    public void close() {
        // No driver cursor or statement to release.
    }

    @Override
    public boolean wasNull() {
        return wasNull;
    }

    @Override
    public @Nullable Object getObject(int index) {
        if (current == null || index < 1) {
            throw new IllegalStateException("Invalid row or column index " + index);
        }
        Object value = current.get(index - 1);
        wasNull = value == null;
        return value;
    }

    @Override
    public <T> @Nullable T getObject(int index, Class<T> type) throws SQLException {
        Object value = getObject(index);
        if (value == null || type.isInstance(value)) {
            return type.cast(value);
        }
        throw new SQLException("Cannot read column " + index + " of type " + value.getClass().getName() +
                " as " + type.getName());
    }

    @Override
    public boolean getBoolean(int index) throws SQLException {
        return Boolean.TRUE.equals(getObject(index, Boolean.class));
    }

    @Override
    public byte getByte(int index) {
        return (byte) getInt(index);
    }

    @Override
    public short getShort(int index) {
        return (short) getInt(index);
    }

    @Override
    public int getInt(int index) {
        var value = (Number) getObject(index);
        return value == null ? 0 : value.intValue();
    }

    @Override
    public long getLong(int index) {
        var value = (Number) getObject(index);
        return value == null ? 0L : value.longValue();
    }

    @Override
    public float getFloat(int index) {
        var value = (Number) getObject(index);
        return value == null ? 0F : value.floatValue();
    }

    @Override
    public double getDouble(int index) {
        var value = (Number) getObject(index);
        return value == null ? 0D : value.doubleValue();
    }

    @Override
    public byte @Nullable [] getBytes(int index) throws SQLException {
        return getObject(index, byte[].class);
    }

    @Override
    public @Nullable BigDecimal getBigDecimal(int index) throws SQLException {
        return getObject(index, BigDecimal.class);
    }

    @Override
    public @Nullable String getString(int index) {
        return (String) getObject(index);
    }

    @Override
    public @Nullable Date getDate(int index) throws SQLException {
        var date = getObject(index, LocalDate.class);
        return date == null ? null : Date.valueOf(date);
    }

    @Override
    public @Nullable Time getTime(int index) throws SQLException {
        var time = getObject(index, LocalTime.class);
        return time == null ? null : Time.valueOf(time);
    }

    @Override
    public @Nullable Timestamp getTimestamp(int index) throws SQLException {
        Object value = getObject(index);
        if (value == null || value instanceof Timestamp) {
            return (Timestamp) value;
        }
        if (value instanceof LocalDateTime local) {
            return Timestamp.from(local.atZone(zoneId).toInstant());
        }
        if (value instanceof OffsetDateTime offset) {
            return Timestamp.from(offset.toInstant());
        }
        throw new SQLException("Cannot read column " + index + " of type " + value.getClass().getName() +
                " as a timestamp");
    }
}
