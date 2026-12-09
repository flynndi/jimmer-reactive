// Jimmer Reactive: Share the row limit and cardinality checks with asynchronous queries.
package org.babyfish.jimmer.sql.ast.query;

import org.babyfish.jimmer.sql.ast.impl.query.MergedTypedRootQueryImpl;

public interface TypedRootQuery<R> {

    @SafeVarargs
    static <R> TypedRootQuery<R> union(TypedRootQuery<R> ... queries) {
        return MergedTypedRootQueryImpl.of("union", queries);
    }

    @SafeVarargs
    static <R> TypedRootQuery<R> unionAll(TypedRootQuery<R> ... queries) {
        return MergedTypedRootQueryImpl.of("union all", queries);
    }

    @SafeVarargs
    static <R> TypedRootQuery<R> minus(TypedRootQuery<R> ... queries) {
        return MergedTypedRootQueryImpl.of("minus", queries);
    }

    @SafeVarargs
    static <R> TypedRootQuery<R> intersect(TypedRootQuery<R> ... queries) {
        return MergedTypedRootQueryImpl.of("intersect", queries);
    }

    /**
     * @deprecated Please view the static method {@link #union(TypedRootQuery[])}
     */
    @Deprecated
    default TypedRootQuery<R> union(TypedRootQuery<R> other) {
        return TypedRootQuery.union(this, other);
    }

    /**
     * @deprecated Please view the static method {@link #unionAll(TypedRootQuery[])}
     */
    @Deprecated
    default TypedRootQuery<R> unionAll(TypedRootQuery<R> other) {
        return TypedRootQuery.unionAll(this, other);
    }

    /**
     * @deprecated Please view the static method {@link #minus(TypedRootQuery[])}
     */
    @Deprecated
    default TypedRootQuery<R> minus(TypedRootQuery<R> other) {
        return TypedRootQuery.minus(this, other);
    }

    /**
     * @deprecated Please view the static method {@link #intersect(TypedRootQuery[])}
     */
    @Deprecated
    default TypedRootQuery<R> intersect(TypedRootQuery<R> other) {
        return TypedRootQuery.intersect(this, other);
    }
}
