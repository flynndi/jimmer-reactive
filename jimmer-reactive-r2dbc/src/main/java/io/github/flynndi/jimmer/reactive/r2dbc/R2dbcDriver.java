package io.github.flynndi.jimmer.reactive.r2dbc;

import java.math.BigInteger;
import java.util.Locale;

import org.babyfish.jimmer.sql.dialect.*;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.runtime.ParameterMarkers;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Statement;

/** Driver wire conventions. The client's dialect still owns SQL generation. */
public enum R2dbcDriver {
    POSTGRESQL(PostgresDialect.class, ParameterMarkers.POSTGRES),
    MYSQL(MySqlDialect.class, null),
    MARIADB(MariaDbDialect.class, null),
    SQL_SERVER(SqlServerDialect.class, (sql, i) -> sql.append("@P").append(i)),
    ORACLE(OracleDialect.class, (sql, i) -> sql.append(":P").append(i)),
    H2(H2Dialect.class, ParameterMarkers.POSTGRES);

    private final Class<? extends Dialect> dialect;
    final @Nullable ParameterMarkers markers;

    R2dbcDriver(Class<? extends Dialect> dialect, @Nullable ParameterMarkers markers) {
        this.dialect = dialect;
        this.markers = markers;
    }

    /** Resolve once, without borrowing a connection (including pooled factories). */
    public static R2dbcDriver from(ConnectionFactory factory) {
        var metadata = factory.getMetadata();
        return forProduct(metadata != null ? metadata.getName() : null);
    }

    static R2dbcDriver forProduct(@Nullable String product) {
        return switch (product == null ? "" : product.strip().toLowerCase(Locale.ROOT)) {
            case "postgresql" -> POSTGRESQL;
            case "mysql" -> MYSQL;
            // Asyncer reports the server edition (e.g. "MySQL Community Server - GPL") on raw connections.
            case String name when name.startsWith("mysql ") -> MYSQL;
            case "mariadb" -> MARIADB;
            case "sql server", "microsoft sql server" -> SQL_SERVER;
            case "oracle", "oracle database" -> ORACLE;
            case "h2" -> H2;
            default -> throw new IllegalArgumentException(
                    "Unknown R2DBC product '" + product + "'. Specify the R2dbcDriver if a proxy hides metadata");
        };
    }

    void validate(Dialect configured) {
        Class<?> type = configured.getClass();
        if (type == R2dbcPostgresDialect.class)
            type = PostgresDialect.class;
        if (type == MySql5Dialect.class)
            type = MySqlDialect.class;
        if (type == dialect)
            return;
        if (type == SQLiteDialect.class || type == TiDBDialect.class)
            throw new IllegalArgumentException("Unsupported R2DBC dialect " + type.getSimpleName());
        // A custom dialect is the application's explicit choice.
        for (var other : values()) {
            if (type == other.dialect) {
                throw new IllegalArgumentException("Dialect " + configured.getClass().getSimpleName() +
                        " conflicts with R2DBC driver " + this + ". Check the dialect and data source");
            }
        }
    }

    boolean supportsGeneratedKeys() {
        return this == MYSQL;
    }

    boolean hasGeneratedKey(@Nullable Object key) {
        // Asyncer synthesizes one row even when the server reports no generated AUTO_INCREMENT value.
        if (this == MYSQL && key instanceof Number number)
            return number instanceof BigInteger id ? id.signum() != 0 : number.longValue() != 0;
        return key != null;
    }

    void bind(Statement statement, int index, @Nullable Object value) {
        if (this == POSTGRESQL) {
            value = R2dbcPostgresDialect.parameter(value);
            if (value == null) {
                // PostgreSQL infers the column type for direct cache log writes.
                statement.bindNull(index, Object.class);
                return;
            }
        } else if (value == null) {
            throw new IllegalArgumentException("Untyped NULL at index " + index + " for " + this +
                    ". Use R2dbcReactiveExecutor with DbNull or supply Parameters.in(type)");
        }
        if (this == ORACLE || this == SQL_SERVER)
            statement.bind("P" + index, value);
        else
            statement.bind(index, value);
    }
}
