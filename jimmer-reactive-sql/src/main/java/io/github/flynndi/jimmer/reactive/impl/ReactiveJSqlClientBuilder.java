package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.*;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.dialect.DefaultDialect;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.impl.FilterManager;
import org.babyfish.jimmer.sql.runtime.EntityManager;

import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

public final class ReactiveJSqlClientBuilder implements ReactiveJSqlClient.Builder {

    private Dialect dialect = DefaultDialect.INSTANCE;
    private EntityManager entityManager;
    private boolean mutationTransactionRequired;
    private final Set<Filter<?>> filters = new LinkedHashSet<>();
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
        this.dialect = dialect != null ? dialect : DefaultDialect.INSTANCE;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setEntityManager(EntityManager entityManager) {
        if (this.entityManager != null && this.entityManager != entityManager) {
            throw new IllegalStateException("The entity manager can only be set once");
        }
        this.entityManager = entityManager;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setMutationTransactionRequired(boolean required) {
        mutationTransactionRequired = required;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder addFilters(Filter<?>... filters) {
        for (Filter<?> filter : filters) {
            if (filter instanceof FilterManager.Exported) {
                throw new IllegalArgumentException("Cannot add a filter exported by a filter manager");
            }
            if (filter != null) {
                this.filters.add(filter);
            }
        }
        return this;
    }

    @Override
    public ReactiveJSqlClientImplementor build() {
        if (manager == null) {
            throw new IllegalStateException("A reactive connection manager is required");
        }
        return new ReactiveJSqlClientImpl(
                dialect, entityManager, filters, mutationTransactionRequired, manager, executor
        );
    }
}
