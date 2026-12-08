package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.*;
import org.babyfish.jimmer.sql.JSqlClient;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;

import java.util.Objects;

public final class ReactiveClientBuilder implements ReactiveSqlClient.Builder {

    private final JSqlClient.Builder delegate = QueryClients.newBuilder();
    private ReactiveConnectionManager manager;
    private ReactiveExecutor executor = ReactiveExecutor.DEFAULT;

    @Override
    public ReactiveClientBuilder setConnectionManager(ReactiveConnectionManager manager) {
        this.manager = Objects.requireNonNull(manager, "manager");
        return this;
    }

    @Override
    public ReactiveClientBuilder setExecutor(ReactiveExecutor executor) {
        this.executor = Objects.requireNonNull(executor, "executor");
        return this;
    }

    @Override
    public ReactiveClientBuilder setDialect(Dialect dialect) {
        delegate.setDialect(dialect);
        return this;
    }

    @Override
    public ReactiveClientBuilder setEntityManager(EntityManager entityManager) {
        delegate.setEntityManager(entityManager);
        return this;
    }

    @Override
    public ReactiveClientBuilder addFilters(Filter<?>... filters) {
        delegate.addFilters(filters);
        return this;
    }

    @Override
    public ReactiveSqlClient build() {
        if (manager == null) {
            throw new IllegalStateException("A reactive connection manager is required");
        }
        var client = (JSqlClientImplementor) delegate.build();
        return new ReactiveSqlClientImpl(new QueryExecution(client, manager, executor, null));
    }
}
