package io.github.flynndi.jimmer.reactive.impl;

import java.math.BigDecimal;
import java.math.BigInteger;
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
        Object value = getObject(index);
        return value instanceof Boolean flag ? flag : integer(index, value, 0, 1) == 1;
    }

    @Override
    public byte getByte(int index) throws SQLException {
        return (byte) integer(index, getObject(index), Byte.MIN_VALUE, Byte.MAX_VALUE);
    }

    @Override
    public short getShort(int index) throws SQLException {
        return (short) integer(index, getObject(index), Short.MIN_VALUE, Short.MAX_VALUE);
    }

    @Override
    public int getInt(int index) throws SQLException {
        return (int) integer(index, getObject(index), Integer.MIN_VALUE, Integer.MAX_VALUE);
    }

    @Override
    public long getLong(int index) throws SQLException {
        return integer(index, getObject(index), Long.MIN_VALUE, Long.MAX_VALUE);
    }

    private static long integer(int index, @Nullable Object value, long min, long max) throws SQLException {
        if (value == null)
            return 0;
        long result;
        try {
            result = switch (value) {
                case Long n -> n;
                case Integer n -> n;
                case Short n -> n;
                case Byte n -> n;
                case BigInteger n -> n.longValueExact();
                default -> decimal(index, value).longValueExact();
            };
        } catch (ArithmeticException ex) {
            throw new SQLException("Cannot read column " + index + " as an exact integer", ex);
        }
        if (result < min || result > max)
            throw new SQLException("Column " + index + " is outside [" + min + ", " + max + "]");
        return result;
    }

    @Override
    public float getFloat(int index) throws SQLException {
        return (float) floating(index, true);
    }

    @Override
    public double getDouble(int index) throws SQLException {
        return floating(index, false);
    }

    private double floating(int index, boolean single) throws SQLException {
        Object value = getObject(index);
        if (value == null)
            return 0;
        if (value instanceof Float f)
            return f;
        if (value instanceof Double d && (!single || !Double.isFinite(d) || d == 0))
            return d;
        BigDecimal number = value instanceof Double d ? new BigDecimal(d) : decimal(index, value);
        double result = single ? number.floatValue() : number.doubleValue();
        if (!Double.isFinite(result) || (result == 0 && number.signum() != 0))
            throw new SQLException("Floating point value out of range in column " + index);
        return result;
    }

    @Override
    public byte @Nullable [] getBytes(int index) throws SQLException {
        return getObject(index, byte[].class);
    }

    @Override
    public @Nullable BigDecimal getBigDecimal(int index) throws SQLException {
        Object value = getObject(index);
        return value == null ? null : decimal(index, value);
    }

    private static BigDecimal decimal(int index, Object value) throws SQLException {
        if (value instanceof BigDecimal decimal)
            return decimal;
        if (value instanceof BigInteger integer)
            return new BigDecimal(integer);
        if (value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte)
            return BigDecimal.valueOf(((Number) value).longValue());
        throw new SQLException("Cannot read column " + index + " of type " + value.getClass().getName() +
                " as an exact number");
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
