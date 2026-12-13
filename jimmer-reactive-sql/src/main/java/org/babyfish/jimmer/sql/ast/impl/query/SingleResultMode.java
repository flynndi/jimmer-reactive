package org.babyfish.jimmer.sql.ast.impl.query;

import java.util.List;

import org.babyfish.jimmer.sql.ast.query.TypedRootQuery;
import org.babyfish.jimmer.sql.exception.EmptyResultException;
import org.babyfish.jimmer.sql.exception.TooManyResultsException;

/** SQL row limit and result cardinality of the four single-row terminals. */
public enum SingleResultMode {
    ONE(true, true),
    ONE_OR_NULL(true, false),
    FIRST(false, true),
    FIRST_OR_NULL(false, false);

    private final boolean unique;
    private final boolean required;

    SingleResultMode(boolean unique, boolean required) {
        this.unique = unique;
        this.required = required;
    }

    public <R> TypedRootQuery<R> limit(TypedRootQuery<R> query) {
        return query instanceof TypedRootQueryImplementor<R> impl ? impl.withLimit(unique ? 2 : 1) : query;
    }

    public <R> R read(List<R> rows) {
        if (rows.isEmpty()) {
            if (required) {
                throw new EmptyResultException();
            }
            return null;
        }
        if (unique && rows.size() > 1) {
            throw new TooManyResultsException();
        }
        return rows.get(0);
    }
}
