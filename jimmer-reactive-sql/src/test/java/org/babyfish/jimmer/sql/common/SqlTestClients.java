package org.babyfish.jimmer.sql.common;

import org.babyfish.jimmer.sql.dialect.DefaultDialect;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;

/** Builds a real client for tests that only prepare SQL or inspect metadata. */
public final class SqlTestClients {
    private SqlTestClients() {
    }

    public static ReactiveJSqlClientImplementor forPlanning() {
        return forPlanning(DefaultDialect.INSTANCE, null);
    }

    public static ReactiveJSqlClientImplementor forPlanning(Dialect dialect, EntityManager entities, Filter<?>... filters) {
        var builder = ReactiveJSqlClient.newBuilder().setDialect(dialect).addFilters(filters);
        if (entities != null) {
            builder.setEntityManager(entities);
        }
        return forPlanning(builder);
    }

    public static ReactiveJSqlClientImplementor forPlanning(ReactiveJSqlClient.Builder builder) {
        builder.setConnectionManager(ReactiveConnectionManager.of(
                () -> {
                    throw new AssertionError("SQL preparation borrowed a connection");
                },
                connection -> {
                    throw new AssertionError("SQL preparation released a connection");
                }));
        return (ReactiveJSqlClientImplementor) builder.build();
    }
}
