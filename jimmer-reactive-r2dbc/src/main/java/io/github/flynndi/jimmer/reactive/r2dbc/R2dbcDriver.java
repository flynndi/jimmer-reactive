package io.github.flynndi.jimmer.reactive.r2dbc;

import java.math.BigInteger;

import org.babyfish.jimmer.sql.dialect.Dialect;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;
import io.github.flynndi.jimmer.reactive.runtime.ParameterMarkers;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Statement;

/** Driver wire conventions. The client's dialect still owns SQL generation. */
public enum R2dbcDriver {
    POSTGRESQL(DatabaseProduct.POSTGRESQL, ParameterMarkers.POSTGRES),
    MYSQL(DatabaseProduct.MYSQL, null),
    MARIADB(DatabaseProduct.MARIADB, null),
    SQL_SERVER(DatabaseProduct.SQL_SERVER, (sql, i) -> sql.append("@P").append(i)),
    ORACLE(DatabaseProduct.ORACLE, (sql, i) -> sql.append(":P").append(i)),
    H2(DatabaseProduct.H2, ParameterMarkers.POSTGRES);

    private final DatabaseProduct product;
    final @Nullable ParameterMarkers markers;

    R2dbcDriver(DatabaseProduct product, @Nullable ParameterMarkers markers) {
        this.product = product;
        this.markers = markers;
    }

    /** Resolve once, without borrowing a connection (including pooled factories). */
    public static R2dbcDriver from(ConnectionFactory factory) {
        var metadata = factory.getMetadata();
        return forProduct(metadata != null ? metadata.getName() : null);
    }

    static R2dbcDriver forProduct(@Nullable String product) {
        var database = DatabaseProduct.fromName(product);
        for (var driver : values()) {
            if (driver.product == database)
                return driver;
        }
        throw new IllegalArgumentException(
                "Unknown R2DBC product '" + product + "'. Specify the R2dbcDriver if a proxy hides metadata");
    }

    void validate(Dialect configured) {
        product.validate(configured, R2dbcPostgresDialect.class);
    }

    public DatabaseProduct product() {
        return product;
    }

    boolean supportsStreaming() {
        return this == POSTGRESQL || this == ORACLE;
    }

    boolean supportsGeneratedKeys() {
        return this == MYSQL || this == MARIADB || this == ORACLE;
    }

    boolean hasGeneratedKey(@Nullable Object key) {
        // Oracle identity columns are numeric. Never treat a ROWID as an entity ID.
        if (this == ORACLE)
            return key instanceof Number;
        // A connector can synthesize a row with a zero key when no AUTO_INCREMENT value was generated.
        if (supportsGeneratedKeys() && key instanceof Number number)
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
