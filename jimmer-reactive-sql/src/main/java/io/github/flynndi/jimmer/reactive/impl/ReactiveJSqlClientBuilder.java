package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.*;
import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.sql.ScalarProviderManager;
import org.babyfish.jimmer.sql.dialect.DefaultDialect;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.impl.FilterManager;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public final class ReactiveJSqlClientBuilder implements ReactiveJSqlClient.Builder {

    private Dialect dialect = DefaultDialect.INSTANCE;
    private EntityManager entityManager;
    private int maxJoinFetchDepth = 3;
    private int defaultBatchSize = DEFAULT_BATCH_SIZE;
    private int defaultListBatchSize = DEFAULT_LIST_BATCH_SIZE;
    private boolean inListPaddingEnabled;
    private boolean expandedInListPaddingEnabled;
    private boolean mutationTransactionRequired;
    private boolean constraintViolationTranslatable = true;
    private final Set<Filter<?>> filters = new LinkedHashSet<>();
    private final Map<Class<?>, ScalarProvider<?, ?>> typeProviders = new HashMap<>();
    private final Map<ImmutableProp, ScalarProvider<?, ?>> propProviders = new HashMap<>();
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
    public ReactiveJSqlClientBuilder setMaxJoinFetchDepth(int maxJoinFetchDepth) {
        this.maxJoinFetchDepth = maxJoinFetchDepth;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setDefaultBatchSize(int size) {
        if (size < 1) {
            throw new IllegalStateException("size cannot be less than 1");
        }
        defaultBatchSize = size;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setDefaultListBatchSize(int size) {
        if (size < 1) {
            throw new IllegalStateException("size cannot be less than 1");
        }
        defaultListBatchSize = size;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setInListPaddingEnabled(boolean enabled) {
        inListPaddingEnabled = enabled;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setExpandedInListPaddingEnabled(boolean enabled) {
        expandedInListPaddingEnabled = enabled;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setMutationTransactionRequired(boolean required) {
        mutationTransactionRequired = required;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setConstraintViolationTranslatable(boolean translatable) {
        constraintViolationTranslatable = translatable;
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
    public ReactiveJSqlClientBuilder addScalarProvider(ScalarProvider<?, ?> provider) {
        var props = provider.getHandledProps();
        if (props != null && !props.isEmpty()) {
            var additions = new HashMap<ImmutableProp, ScalarProvider<?, ?>>();
            for (var prop : props) {
                checkScalarProp(prop);
                if (additions.put(prop, provider) != null) {
                    throw new IllegalStateException("Repeated scalar provider property " + prop);
                }
            }
            propProviders.putAll(additions);
        } else {
            var type = provider.getScalarType();
            if (!(type instanceof Class<?> cls) || cls.isArray() || Iterable.class.isAssignableFrom(cls) ||
                    Map.class.isAssignableFrom(cls) || Classes.primitiveTypeOf(cls).isPrimitive() ||
                    cls == String.class || cls == BigDecimal.class || cls == BigInteger.class) {
                throw new IllegalArgumentException("Use a property-specific scalar provider for " + type);
            }
            if (typeProviders.putIfAbsent(cls, provider) != null) {
                throw new IllegalStateException("Scalar provider already registered for " + cls.getName());
            }
        }
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setScalarProvider(ImmutableProp prop, ScalarProvider<?, ?> provider) {
        checkScalarProp(prop);
        propProviders.put(prop, Objects.requireNonNull(provider, "provider"));
        return this;
    }

    private void checkScalarProp(ImmutableProp prop) {
        Objects.requireNonNull(prop, "prop");
        if (prop != prop.toOriginal() || (!prop.isScalar(TargetLevel.ENTITY) && !prop.isScalarList())) {
            throw new IllegalArgumentException("Expected an original scalar property: " + prop);
        }
        if (propProviders.containsKey(prop)) {
            throw new IllegalStateException("Scalar provider already registered for " + prop);
        }
    }

    @Override
    public ReactiveJSqlClientImplementor build() {
        if (manager == null) {
            throw new IllegalStateException("A reactive connection manager is required");
        }
        return new ReactiveJSqlClientImpl(
                dialect, entityManager, filters, new ReactiveJSqlClientImpl.Options(
                        maxJoinFetchDepth, defaultBatchSize, defaultListBatchSize,
                        inListPaddingEnabled, expandedInListPaddingEnabled,
                        mutationTransactionRequired, constraintViolationTranslatable
                ), manager, executor,
                new ScalarProviderManager(dialect, new DeferredJsonCodec(), typeProviders, propProviders)
        );
    }
}
