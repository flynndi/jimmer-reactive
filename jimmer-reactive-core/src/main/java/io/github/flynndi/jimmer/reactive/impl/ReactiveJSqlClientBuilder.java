package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.*;
import org.babyfish.jimmer.sql.JSqlClient;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;

import java.util.Objects;

public final class ReactiveJSqlClientBuilder implements ReactiveJSqlClient.Builder {

    private final JSqlClient.Builder delegate = QueryClients.newBuilder();
    private ReactiveConnectionManager manager;
    private ReactiveExecutor executor = ReactiveExecutor.DEFAULT;

    @Override
    public ReactiveJSqlClientBuilder setConnectionManager(ReactiveConnectionManager manager) {
        this.manager = Objects.requireNonNull(manager, "manager");
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setExecutor(ReactiveExecutor executor) {
        this.executor = Objects.requireNonNull(executor, "executor");
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setDialect(Dialect dialect) {
        delegate.setDialect(dialect);
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setEntityManager(EntityManager entityManager) {
        delegate.setEntityManager(entityManager);
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setMutationTransactionRequired(boolean required) {
        delegate.setMutationTransactionRequired(required);
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder addFilters(Filter<?>... filters) {
        delegate.addFilters(filters);
        return this;
    }

    @Override
    public ReactiveJSqlClient build() {
        if (manager == null) {
            throw new IllegalStateException("A reactive connection manager is required");
        }
        var client = (JSqlClientImplementor) delegate.build();
        return new ReactiveJSqlClientImpl(new QueryExecution(client, manager, executor, null));
    }
}
