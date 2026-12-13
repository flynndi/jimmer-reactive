package io.github.flynndi.jimmer.reactive.runtime;

import java.lang.reflect.Array;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Arrays;

import org.babyfish.jimmer.sql.collection.TypedList;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.jspecify.annotations.Nullable;

/** Convert Jimmer values to the Java scalar and array types accepted by PostgreSQL drivers. */
public final class PostgresParameters {

    private PostgresParameters() {
    }

    public static @Nullable Object convert(@Nullable Object value) {
        return value instanceof TypedList<?> list ? arrayParameter(list) : scalarParameter(value);
    }

    private static @Nullable Object scalarParameter(@Nullable Object value) {
        return value instanceof PostgresJsonDialect.Jsonb json ? json.value() : temporalParameter(value);
    }

    private static Object[] arrayParameter(TypedList<?> list) {
        Object[] values = list.toArray();
        Class<?> source = values.getClass().getComponentType();
        Class<?> component = source;
        // A mapped property carries its component type even when empty. Jimmer IN predicates
        // produce Object[] with non-null elements of the property's SQL type.
        if (source == Object.class) {
            for (Object value : values) {
                Object scalar = DbLiteral.unwrap(value);
                if (scalar != null) {
                    component = scalar.getClass();
                    break;
                }
            }
        }
        Class<?> target = nativeType(component);
        if (source == target && component != PostgresJsonDialect.Jsonb.class) {
            return values;
        }
        Object[] converted = (Object[]) Array.newInstance(target, values.length);
        for (int i = 0; i < values.length; i++) {
            Object value = scalarParameter(DbLiteral.unwrap(values[i]));
            if (value != null && !target.isInstance(value)) {
                // A scalar provider can produce more than one concrete type (e.g. JSON or Number).
                converted = Arrays.copyOf(converted, values.length, Object[].class);
                target = Object.class;
            }
            converted[i] = value;
        }
        return converted;
    }

    /** Also used for typed NULL parameters, which have no value to convert. */
    public static Class<?> nativeType(Class<?> component) {
        if (component == PostgresJsonDialect.Jsonb.class) {
            return Object.class;
        }
        if (component == Instant.class || component == ZonedDateTime.class) {
            return OffsetDateTime.class;
        }
        if (component == java.sql.Date.class) {
            return LocalDate.class;
        }
        if (component == java.sql.Time.class) {
            return LocalTime.class;
        }
        if (java.util.Date.class.isAssignableFrom(component)) {
            return LocalDateTime.class;
        }
        return component;
    }

    private static @Nullable Object temporalParameter(@Nullable Object value) {
        return switch (value) {
            case Instant instant -> instant.atOffset(ZoneOffset.UTC);
            case ZonedDateTime time -> time.toOffsetDateTime();
            case java.sql.Timestamp timestamp -> timestamp.toLocalDateTime();
            case java.sql.Date date -> date.toLocalDate();
            case java.sql.Time time -> time.toLocalTime();
            case java.util.Date date -> LocalDateTime.ofInstant(date.toInstant(), ZoneId.systemDefault());
            case null, default -> value;
        };
    }
}
