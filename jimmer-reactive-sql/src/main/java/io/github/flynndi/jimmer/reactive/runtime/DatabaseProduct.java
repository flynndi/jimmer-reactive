package io.github.flynndi.jimmer.reactive.runtime;

import java.util.Locale;

import org.babyfish.jimmer.sql.dialect.*;
import org.jspecify.annotations.Nullable;

/** Product names and default dialects shared by the drivers. Explicit dialects take precedence. */
public enum DatabaseProduct {
    POSTGRESQL(PostgresDialect.class),
    MYSQL(MySqlDialect.class),
    MARIADB(MariaDbDialect.class),
    SQL_SERVER(SqlServerDialect.class),
    ORACLE(OracleDialect.class),
    H2(H2Dialect.class);

    private final Class<? extends Dialect> dialect;

    DatabaseProduct(Class<? extends Dialect> dialect) {
        this.dialect = dialect;
    }

    public static @Nullable DatabaseProduct fromName(@Nullable String product) {
        return switch (product == null ? "" : product.strip().toLowerCase(Locale.ROOT)) {
            case "postgresql" -> POSTGRESQL;
            case "mysql" -> MYSQL;
            // Asyncer reports the server edition (e.g. "MySQL Community Server - GPL") on raw connections.
            case String name when name.startsWith("mysql ") -> MYSQL;
            case "mariadb" -> MARIADB;
            case "sql server", "microsoft sql server" -> SQL_SERVER;
            // r2dbc-mssql includes the server version and edition in connection metadata.
            case String name when name.startsWith("microsoft sql server ") -> SQL_SERVER;
            case "oracle", "oracle database" -> ORACLE;
            case "h2" -> H2;
            default -> null;
        };
    }

    public Dialect defaultDialect() {
        return switch (this) {
            case POSTGRESQL -> new PostgresDialect();
            case MYSQL -> new MySqlDialect();
            case MARIADB -> new MariaDbDialect();
            case SQL_SERVER -> new SqlServerDialect();
            case ORACLE -> new OracleDialect();
            case H2 -> new H2Dialect();
        };
    }

    /** Operations on system catalogs require a known dialect family, including its custom subclasses. */
    public boolean matches(Dialect configured) {
        if (this == MYSQL)
            return configured instanceof MySql5Dialect && !(configured instanceof MariaDbDialect);
        return dialect.isInstance(configured);
    }

    /** Reject conflicts for built-in dialects only. Applications may supply a custom subclass. */
    public void validate(Dialect configured, Class<? extends PostgresJsonDialect> postgresDialect) {
        Class<?> type = configured.getClass();
        if (type == postgresDialect)
            type = PostgresDialect.class;
        if (type == MySql5Dialect.class)
            type = MySqlDialect.class;
        if (type == dialect)
            return;
        if (type == SQLiteDialect.class || type == TiDBDialect.class)
            throw new IllegalArgumentException("Unsupported database dialect " + type.getSimpleName());
        for (var other : values()) {
            if (type == other.dialect) {
                throw new IllegalArgumentException("Dialect " + configured.getClass().getSimpleName() +
                        " conflicts with database " + this + ". Check the dialect and data source");
            }
        }
    }
}
