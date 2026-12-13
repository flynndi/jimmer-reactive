package io.github.flynndi.jimmer.reactive.vertx;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;
import io.vertx.pgclient.PgException;
import io.vertx.sqlclient.DatabaseException;

/** Loaded only for a PostgreSQL driver failure. */
final class PostgresErrors {

    static @Nullable UniqueConstraintViolation uniqueViolation(DatabaseException error) {
        if (error instanceof PgException pg && PostgresDialect.UNIQUE_VIOLATION_SQL_STATE.equals(pg.getSqlState())) {
            return new UniqueConstraintViolation(pg.getSqlState(), pg.getConstraint(), pg.getSchema(), pg.getTable(), pg);
        }
        return null;
    }
}
