package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import io.vertx.sqlclient.spi.Driver;
import org.babyfish.jimmer.sql.collection.TypedList;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.jspecify.annotations.Nullable;

import java.lang.reflect.Array;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;

/** Adapts a Vert.x connection without taking ownership of it or its transaction. */
public final class VertxReactiveConnection implements ReactiveConnection {

    private final SqlConnection connection;

    private final @Nullable ParameterMarkers markers;

    public VertxReactiveConnection(SqlConnection connection) {
        this(connection, null);
    }

    /** An explicit driver determines the placeholder syntax even if the connection hides its metadata. */
    public VertxReactiveConnection(SqlConnection connection, @Nullable Driver<?> driver) {
        this.connection = Objects.requireNonNull(connection, "connection");
        // Jimmer binds a new value for every occurrence, so the two zero-based indices match.
        this.markers = driver != null ? (sql, index) -> driver.appendQueryPlaceholder(sql, index, index) : null;
    }

    /** Borrows a connection for each operation. The application retains ownership of the pool. */
    public static ReactiveConnectionManager manager(Pool pool) {
        return manager(pool, null);
    }

    public static ReactiveConnectionManager manager(Pool pool, @Nullable Driver<?> driver) {
        Objects.requireNonNull(pool, "pool");
        return ReactiveConnectionManager.of(
                () -> pool.getConnection().map(c -> new VertxReactiveConnection(c, driver)).toCompletionStage(),
                borrowed -> borrowed.connection.close().toCompletionStage()
        );
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<@Nullable Object> args) {
        Tuple tuple = Tuple.tuple();
        for (Object arg : args) {
            tuple.addValue(arg instanceof TypedList<?> list ? arrayParameter(list) : scalarParameter(arg));
        }
        return connection.preparedQuery(sql).execute(tuple).map(rows -> {
            var result = new ArrayList<ReactiveResultSet.Row>(rows.size());
            for (var row : rows) {
                result.add(row::getValue);
            }
            return new ReactiveResultSet(result);
        }).toCompletionStage();
    }

    private static @Nullable Object scalarParameter(@Nullable Object value) {
        return value instanceof VertxPostgresDialect.Jsonb json ? json.value() : temporalParameter(value);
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
        Class<?> target = nativeArrayComponent(component);
        if (source == target && component != VertxPostgresDialect.Jsonb.class) {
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

    private static Class<?> nativeArrayComponent(Class<?> component) {
        if (component == VertxPostgresDialect.Jsonb.class) {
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

    @Override
    public String renderSql(String sql, List<Integer> variablePositions, int parameterCount) {
        if (markers != null) {
            return markers.render(sql, variablePositions, parameterCount);
        }
        // Keep metadata access inside the managed operation, after acquisition has succeeded.
        var meta = connection.databaseMetadata();
        return meta != null && "PostgreSQL".equalsIgnoreCase(meta.productName())
                ? ParameterMarkers.POSTGRES.render(sql, variablePositions, parameterCount)
                : Objects.requireNonNull(sql, "sql");
    }

    /** Reflects transactions started through the Vert.x API on this connection. */
    @Override
    public boolean isTransactionActive() {
        return connection.transaction() != null;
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
