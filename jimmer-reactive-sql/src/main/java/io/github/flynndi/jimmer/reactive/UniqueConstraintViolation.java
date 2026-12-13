package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.jspecify.annotations.Nullable;

/** Structured driver diagnostics, including when the database cannot be queried after the error. */
public final class UniqueConstraintViolation extends ExecutionException {

    private final String sqlState;
    private final @Nullable String constraint;
    private final @Nullable String schema;
    private final @Nullable String table;

    public UniqueConstraintViolation(String sqlState, @Nullable String constraint,
            @Nullable String schema, @Nullable String table, Throwable cause) {
        super(cause.getMessage(), cause);
        this.sqlState = sqlState;
        this.constraint = constraint;
        this.schema = schema;
        this.table = table;
    }

    public String getSqlState() {
        return sqlState;
    }

    public @Nullable String getConstraint() {
        return constraint;
    }

    public @Nullable String getSchema() {
        return schema;
    }

    public @Nullable String getTable() {
        return table;
    }
}
