package io.github.flynndi.jimmer.reactive.r2dbc;

import org.babyfish.jimmer.jackson.ClassUtils;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;
import io.r2dbc.postgresql.api.PostgresqlException;
import io.r2dbc.spi.R2dbcDataIntegrityViolationException;

final class PostgresErrors {
    private static final boolean DRIVER_PRESENT = ClassUtils.classExists("io.r2dbc.postgresql.api.PostgresqlException");

    static boolean isServerError(Throwable error) {
        return DRIVER_PRESENT && error instanceof PostgresqlException;
    }

    static @Nullable UniqueConstraintViolation uniqueViolation(Throwable error) {
        if (DRIVER_PRESENT && error instanceof R2dbcDataIntegrityViolationException db &&
                PostgresDialect.UNIQUE_VIOLATION_SQL_STATE.equals(db.getSqlState()) && db instanceof PostgresqlException pg) {
            var details = pg.getErrorDetails();
            return new UniqueConstraintViolation(db.getSqlState(), details.getConstraintName().orElse(null),
                    details.getSchemaName().orElse(null), details.getTableName().orElse(null), db);
        }
        return null;
    }
}
