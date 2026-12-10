package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;
import io.vertx.pgclient.PgException;
import io.vertx.sqlclient.DatabaseException;
import org.jspecify.annotations.Nullable;

/** Loaded only for a PostgreSQL driver failure. */
final class PostgresErrors {
    private static final String UNIQUE_VIOLATION = "23505";

    static @Nullable UniqueConstraintViolation uniqueViolation(DatabaseException error) {
        if (error instanceof PgException pg && UNIQUE_VIOLATION.equals(pg.getSqlState())) {
            return new UniqueConstraintViolation(pg.getSqlState(), pg.getConstraint(), pg.getSchema(), pg.getTable(), pg);
        }
        return null;
    }
}
