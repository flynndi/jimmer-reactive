package io.github.flynndi.jimmer.reactive.impl;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.meta.EmbeddedLevel;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.DraftInterceptorManager;
import org.babyfish.jimmer.sql.DraftPreProcessor;
import org.babyfish.jimmer.sql.DraftPreProcessorManager;
import org.babyfish.jimmer.sql.EnumType;
import org.babyfish.jimmer.sql.ScalarProviderManager;
import org.babyfish.jimmer.sql.Serialized;
import org.babyfish.jimmer.sql.association.meta.AssociationProp;
import org.babyfish.jimmer.sql.cache.CacheAbandonedCallback;
import org.babyfish.jimmer.sql.di.AopProxyProvider;
import org.babyfish.jimmer.sql.dialect.DefaultDialect;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.event.TriggerType;
import org.babyfish.jimmer.sql.event.binlog.BinLogPropReader;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.impl.FilterManager;
import org.babyfish.jimmer.sql.filter.impl.LogicalDeletedFilterProvider;
import org.babyfish.jimmer.sql.meta.*;
import org.babyfish.jimmer.sql.runtime.DefaultDatabaseNamingStrategy;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.IdOnlyTargetCheckingLevel;
import org.babyfish.jimmer.sql.runtime.LogicalDeletedBehavior;
import org.babyfish.jimmer.sql.runtime.PropScalarProviderFactory;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.di.ReactiveLogicalDeletedValueGeneratorProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveTransientResolverProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveInitializer;

public final class ReactiveJSqlClientBuilder implements ReactiveJSqlClient.Builder {

    private Dialect dialect = DefaultDialect.INSTANCE;
    private DatabaseSchemaStrategy databaseSchemaStrategy = DatabaseSchemaStrategy.IMPLICIT;
    private DatabaseNamingStrategy databaseNamingStrategy = DefaultDatabaseNamingStrategy.UPPER_CASE;
    private MetaStringResolver metaStringResolver = MetaStringResolver.NO_OP;
    private ReactiveTransientResolverProvider transientResolverProvider = new ReactiveTransientResolverProvider() {
    };
    private ZoneId zoneId;
    private TriggerType triggerType;
    private JsonCodec<?> binLogJsonCodec;
    private final Map<ImmutableProp, BinLogPropReader> binLogPropReaders = new HashMap<>();
    private final Map<Class<?>, BinLogPropReader> binLogTypeReaders = new HashMap<>();
    private JsonCodec<?> jsonCodec;
    private JsonCodec<?> serializedJsonCodec;
    private final Map<Class<?>, JsonCodec<?>> serializedTypeJsonCodecMap = new HashMap<>();
    private final Map<ImmutableProp, JsonCodec<?>> serializedPropJsonCodecMap = new HashMap<>();
    private Function<ImmutableProp, ScalarProvider<?, ?>> defaultJsonProviderCreator;
    private EnumType.Strategy defaultEnumStrategy = EnumType.Strategy.NAME;
    private boolean foreignKeyEnabledByDefault = true;
    private ReferenceFetchType defaultReferenceFetchType = ReferenceFetchType.SELECT;
    private int offsetOptimizingThreshold = Integer.MAX_VALUE;
    private boolean reverseSortOptimizationEnabled;
    private EntityManager entityManager;
    private ReactiveUserIdGeneratorProvider userIdGeneratorProvider = ReactiveUserIdGeneratorProvider.DEFAULT;
    private final Map<Class<?>, IdGenerator> idGeneratorMap = new HashMap<>();
    private ReactiveLogicalDeletedValueGeneratorProvider logicalDeletedValueGeneratorProvider = ReactiveLogicalDeletedValueGeneratorProvider.DEFAULT;
    private LogicalDeletedBehavior logicalDeletedBehavior = LogicalDeletedBehavior.DEFAULT;
    private int maxJoinFetchDepth = 3;
    private int defaultBatchSize = DEFAULT_BATCH_SIZE;
    private int defaultListBatchSize = DEFAULT_LIST_BATCH_SIZE;
    private boolean inListPaddingEnabled;
    private boolean expandedInListPaddingEnabled;
    private boolean mutationTransactionRequired;
    private boolean defaultTypeChangeAllowed;
    private boolean defaultSaveReturningEnabled = true;
    private boolean defaultSaveResultReadsAllProperties;
    private boolean constraintViolationTranslatable = true;
    private boolean defaultDissociationActionCheckable = true;
    private boolean dissociationLogicalDeleteEnabled;
    private int maxCommandJoinCount = 2;
    private IdOnlyTargetCheckingLevel idOnlyTargetCheckingLevel = IdOnlyTargetCheckingLevel.NONE;
    private boolean targetTransferable;
    private AopProxyProvider aopProxyProvider = Object::getClass;
    private final Set<ReactiveCustomizer> customizers = new LinkedHashSet<>();
    private final Set<ReactiveInitializer> initializers = new LinkedHashSet<>();
    private final Set<DraftPreProcessor<?>> draftPreProcessors = new LinkedHashSet<>();
    private final Set<DraftInterceptor<?, ?>> draftInterceptors = new LinkedHashSet<>();
    private final Set<ReactiveExceptionTranslator<?>> exceptionTranslators = new LinkedHashSet<>();
    private final Set<Filter<?>> filters = new LinkedHashSet<>();
    private final Set<Filter<?>> disabledFilters = new LinkedHashSet<>();
    private final Map<Class<?>, ScalarProvider<?, ?>> typeProviders = new HashMap<>();
    private final Map<ImmutableProp, ScalarProvider<?, ?>> propProviders = new HashMap<>();
    private PropScalarProviderFactory propScalarProviderFactory;
    private ReactiveConnectionManager manager;
    private ReactiveConnectionManager slaveConnectionManager;
    private String cacheDataSource;
    private ReactiveCacheFactory cacheFactory;
    private final Set<CacheAbandonedCallback> cacheCallbacks = new LinkedHashSet<>();
    private ReactiveTransactionCacheOperator transactionCacheOperator;
    private ReactiveExecutor executor = ReactiveExecutor.DEFAULT;
    private SqlFormatter sqlFormatter = SqlFormatter.SIMPLE;
    private boolean sqlLoggingEnabled;
    private List<String> executorContextPrefixes = List.of();

    @Override
    public ReactiveJSqlClientBuilder setTransientResolverProvider(ReactiveTransientResolverProvider provider) {
        transientResolverProvider = Objects.requireNonNull(provider, "provider");
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setSqlFormatter(SqlFormatter formatter) {
        sqlFormatter = formatter != null ? formatter : SqlFormatter.SIMPLE;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setSqlLoggingEnabled(boolean enabled) {
        sqlLoggingEnabled = enabled;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setExecutorContextPrefixes(Collection<String> prefixes) {
        executorContextPrefixes = prefixes == null ? List.of()
                : prefixes.stream()
                        .filter(prefix -> prefix != null && !prefix.isEmpty()).distinct().sorted().toList();
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setConnectionManager(ReactiveConnectionManager manager) {
        this.manager = Objects.requireNonNull(manager, "manager");
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setSlaveConnectionManager(ReactiveConnectionManager manager) {
        slaveConnectionManager = manager;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setCacheFactory(ReactiveCacheFactory factory) {
        cacheDataSource = null;
        cacheFactory = Objects.requireNonNull(factory, "factory");
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setCacheFactory(String dataSource, ReactiveCacheFactory factory) {
        cacheDataSource = Objects.requireNonNull(dataSource, "dataSource");
        cacheFactory = Objects.requireNonNull(factory, "factory");
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder addCacheAbandonedCallback(CacheAbandonedCallback callback) {
        cacheCallbacks.add(Objects.requireNonNull(callback, "callback"));
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder addCacheAbandonedCallbacks(Collection<? extends CacheAbandonedCallback> callbacks) {
        callbacks.forEach(this::addCacheAbandonedCallback);
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setTransactionCacheOperator(ReactiveTransactionCacheOperator operator) {
        transactionCacheOperator = operator;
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
    public ReactiveJSqlClientBuilder setIdGenerator(IdGenerator idGenerator) {
        return setIdGenerator(null, idGenerator);
    }

    @Override
    public ReactiveJSqlClientBuilder setIdGenerator(Class<?> entityType, IdGenerator idGenerator) {
        if (idGenerator != null) {
            idGeneratorMap.put(entityType, idGenerator);
        } else {
            idGeneratorMap.remove(entityType);
        }
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setUserIdGeneratorProvider(ReactiveUserIdGeneratorProvider provider) {
        userIdGeneratorProvider = Objects.requireNonNull(provider, "provider");
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setLogicalDeletedValueGeneratorProvider(
            ReactiveLogicalDeletedValueGeneratorProvider provider) {
        logicalDeletedValueGeneratorProvider = Objects.requireNonNull(provider, "provider");
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setDatabaseSchemaStrategy(DatabaseSchemaStrategy strategy) {
        databaseSchemaStrategy = strategy != null ? strategy : DatabaseSchemaStrategy.IMPLICIT;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setDatabaseNamingStrategy(DatabaseNamingStrategy strategy) {
        databaseNamingStrategy = strategy != null ? strategy : DefaultDatabaseNamingStrategy.UPPER_CASE;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setMetaStringResolver(MetaStringResolver resolver) {
        metaStringResolver = resolver != null ? resolver : MetaStringResolver.NO_OP;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setZoneId(ZoneId zoneId) {
        this.zoneId = zoneId;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setTriggerType(TriggerType triggerType) {
        this.triggerType = triggerType;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setDefaultBinLogJsonCodec(JsonCodec<?> jsonCodec) {
        binLogJsonCodec = jsonCodec;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setBinLogPropReader(ImmutableProp prop, BinLogPropReader reader) {
        if (prop.isEmbedded(EmbeddedLevel.BOTH) || !prop.isScalar(TargetLevel.ENTITY) ||
                !prop.isColumnDefinition() || prop instanceof AssociationProp) {
            throw new IllegalArgumentException("Expected a scalar column for a binlog reader: " + prop);
        }
        binLogPropReaders.put(prop, Objects.requireNonNull(reader, "reader"));
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setBinLogPropReader(Class<?> propType, BinLogPropReader reader) {
        if (propType == void.class)
            throw new IllegalArgumentException("Cannot register a binlog reader for void");
        binLogTypeReaders.put(Objects.requireNonNull(propType, "propType"), Objects.requireNonNull(reader, "reader"));
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setJsonCodec(JsonCodec<?> jsonCodec) {
        this.jsonCodec = jsonCodec;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setDefaultSerializedTypeJsonCodec(JsonCodec<?> jsonCodec) {
        serializedJsonCodec = jsonCodec;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setSerializedTypeJsonCodec(Class<?> type, JsonCodec<?> jsonCodec) {
        if (type == null || type == Object.class) {
            return setDefaultSerializedTypeJsonCodec(jsonCodec);
        }
        if (jsonCodec != null) {
            serializedTypeJsonCodecMap.put(type, jsonCodec);
        } else {
            serializedTypeJsonCodecMap.remove(type);
        }
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setSerializedPropJsonCodec(ImmutableProp prop, JsonCodec<?> jsonCodec) {
        if (prop.getAnnotation(Serialized.class) == null) {
            throw new IllegalArgumentException("Cannot configure a JSON codec for " + prop + " without @Serialized");
        }
        if (jsonCodec != null) {
            serializedPropJsonCodecMap.put(prop.toOriginal(), jsonCodec);
        } else {
            serializedPropJsonCodecMap.remove(prop.toOriginal());
        }
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setDefaultJsonProviderCreator(Function<ImmutableProp, ScalarProvider<?, ?>> creator) {
        defaultJsonProviderCreator = creator;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setDefaultEnumStrategy(EnumType.Strategy strategy) {
        defaultEnumStrategy = strategy != null ? strategy : EnumType.Strategy.NAME;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setForeignKeyEnabledByDefault(boolean enabled) {
        foreignKeyEnabledByDefault = enabled;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setDefaultReferenceFetchType(ReferenceFetchType defaultReferenceFetchType) {
        if (defaultReferenceFetchType == null || defaultReferenceFetchType == ReferenceFetchType.AUTO) {
            throw new IllegalArgumentException("The default reference fetch type cannot be null or \"AUTO\"");
        }
        this.defaultReferenceFetchType = defaultReferenceFetchType;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setOffsetOptimizingThreshold(int threshold) {
        if (threshold < 0) {
            throw new IllegalArgumentException("`threshold` cannot be negative number");
        }
        offsetOptimizingThreshold = threshold;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setReverseSortOptimizationEnabled(boolean enabled) {
        reverseSortOptimizationEnabled = enabled;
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
    public ReactiveJSqlClientBuilder setDefaultTypeChangeAllowed(boolean allowed) {
        defaultTypeChangeAllowed = allowed;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setMutationTransactionRequired(boolean required) {
        mutationTransactionRequired = required;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setDefaultSaveReturningEnabled(boolean enabled) {
        defaultSaveReturningEnabled = enabled;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setDefaultSaveResultReadsAllProperties(boolean readsAllProperties) {
        defaultSaveResultReadsAllProperties = readsAllProperties;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setConstraintViolationTranslatable(boolean translatable) {
        constraintViolationTranslatable = translatable;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setDefaultDissociateActionCheckable(boolean checkable) {
        defaultDissociationActionCheckable = checkable;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setDissociationLogicalDeleteEnabled(boolean enabled) {
        dissociationLogicalDeleteEnabled = enabled;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setMaxCommandJoinCount(int maxCommandJoinCount) {
        if (maxCommandJoinCount < 0 || maxCommandJoinCount > 8) {
            throw new IllegalArgumentException("maxCommandJoinCount must be between 0 and 8");
        }
        this.maxCommandJoinCount = maxCommandJoinCount;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setIdOnlyTargetCheckingLevel(IdOnlyTargetCheckingLevel checkingLevel) {
        idOnlyTargetCheckingLevel = checkingLevel != null ? checkingLevel : IdOnlyTargetCheckingLevel.NONE;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setTargetTransferable(boolean targetTransferable) {
        this.targetTransferable = targetTransferable;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setLogicalDeletedBehavior(LogicalDeletedBehavior behavior) {
        logicalDeletedBehavior = behavior != null ? behavior : LogicalDeletedBehavior.DEFAULT;
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder setAopProxyProvider(AopProxyProvider provider) {
        aopProxyProvider = Objects.requireNonNull(provider, "provider");
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder addFilters(Filter<?>... filters) {
        return addFilters(Arrays.asList(filters));
    }

    @Override
    public ReactiveJSqlClientBuilder addFilters(Collection<? extends Filter<?>> filters) {
        return addFilters(filters, false);
    }

    @Override
    public ReactiveJSqlClientBuilder addDisabledFilters(Filter<?>... filters) {
        return addDisabledFilters(Arrays.asList(filters));
    }

    @Override
    public ReactiveJSqlClientBuilder addDisabledFilters(Collection<? extends Filter<?>> filters) {
        return addFilters(filters, true);
    }

    private ReactiveJSqlClientBuilder addFilters(Collection<? extends Filter<?>> filters, boolean disabled) {
        for (Filter<?> filter : filters) {
            if (filter instanceof FilterManager.Exported) {
                throw new IllegalArgumentException("Cannot add a filter exported by a filter manager");
            }
            if (filter != null) {
                this.filters.add(filter);
                if (disabled) {
                    disabledFilters.add(filter);
                }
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
    public ReactiveJSqlClientBuilder addPropScalarProviderFactory(PropScalarProviderFactory factory) {
        propScalarProviderFactory = PropScalarProviderFactory.combine(propScalarProviderFactory, factory);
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
    public int getDefaultBatchSize() {
        return defaultBatchSize;
    }

    @Override
    public int getDefaultListBatchSize() {
        return defaultListBatchSize;
    }

    @Override
    public ReactiveJSqlClientBuilder addCustomizers(ReactiveCustomizer... customizers) {
        return addCustomizers(Arrays.asList(customizers));
    }

    @Override
    public ReactiveJSqlClientBuilder addCustomizers(Collection<? extends ReactiveCustomizer> customizers) {
        for (var customizer : customizers) {
            if (customizer != null)
                this.customizers.add(customizer);
        }
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder addInitializers(ReactiveInitializer... initializers) {
        return addInitializers(Arrays.asList(initializers));
    }

    @Override
    public ReactiveJSqlClientBuilder addInitializers(Collection<? extends ReactiveInitializer> initializers) {
        for (var initializer : initializers) {
            if (initializer != null)
                this.initializers.add(initializer);
        }
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder addDraftPreProcessor(DraftPreProcessor<?> draftPreProcessor) {
        if (draftPreProcessor != null)
            draftPreProcessors.add(draftPreProcessor);
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder addDraftPreProcessors(DraftPreProcessor<?>... draftPreProcessors) {
        return addDraftPreProcessors(Arrays.asList(draftPreProcessors));
    }

    @Override
    public ReactiveJSqlClientBuilder addDraftPreProcessors(Collection<? extends DraftPreProcessor<?>> draftPreProcessors) {
        draftPreProcessors.forEach(this::addDraftPreProcessor);
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder addDraftInterceptor(DraftInterceptor<?, ?> draftInterceptor) {
        if (draftInterceptor != null)
            draftInterceptors.add(draftInterceptor);
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder addDraftInterceptors(DraftInterceptor<?, ?>... draftInterceptors) {
        return addDraftInterceptors(Arrays.asList(draftInterceptors));
    }

    @Override
    public ReactiveJSqlClientBuilder addDraftInterceptors(Collection<? extends DraftInterceptor<?, ?>> draftInterceptors) {
        draftInterceptors.forEach(this::addDraftInterceptor);
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder addExceptionTranslator(ReactiveExceptionTranslator<?> exceptionTranslator) {
        if (exceptionTranslator != null)
            exceptionTranslators.add(exceptionTranslator);
        return this;
    }

    @Override
    public ReactiveJSqlClientBuilder addExceptionTranslators(
            Collection<? extends ReactiveExceptionTranslator<?>> exceptionTranslators) {
        exceptionTranslators.forEach(this::addExceptionTranslator);
        return this;
    }

    @Override
    public ReactiveJSqlClientImplementor build() {
        for (var customizer : customizers) {
            try {
                customizer.customize(this);
            } catch (Exception ex) {
                throw new ExecutionException("Failed to customize reactive SQL client", ex);
            }
        }
        if (manager == null) {
            throw new IllegalStateException("A reactive connection manager is required");
        }
        if (transactionCacheOperator != null && !(dialect instanceof PostgresDialect)) {
            throw new IllegalStateException("Transaction cache requires a PostgreSQL dialect, got " +
                    dialect.getClass().getName());
        }
        ForeignKeyStrategy foreignKeyStrategy;
        if (!dialect.isForeignKeySupported()) {
            foreignKeyStrategy = ForeignKeyStrategy.FORCED_FAKE;
        } else {
            foreignKeyStrategy = foreignKeyEnabledByDefault ? ForeignKeyStrategy.REAL : ForeignKeyStrategy.FAKE;
        }
        var codec = serializedJsonCodec != null ? serializedJsonCodec : jsonCodec;
        var scalarProviders = new ScalarProviderManager(
                typeProviders, propProviders, propScalarProviderFactory,
                codec != null ? codec : new DeferredJsonCodec(),
                serializedTypeJsonCodecMap, serializedPropJsonCodecMap,
                defaultJsonProviderCreator, defaultEnumStrategy, dialect);
        var metadataStrategy = new MetadataStrategy(
                databaseSchemaStrategy, databaseNamingStrategy, foreignKeyStrategy,
                dialect, scalarProviders, metaStringResolver);
        var filterManager = new FilterManager(
                aopProxyProvider, new LogicalDeletedFilterProvider(logicalDeletedBehavior, Map.of(), Map.of(), ""),
                List.copyOf(filters), disabledFilters);
        var client = new ReactiveJSqlClientImpl(
                dialect, entityManager, filterManager, new Options(this), manager, executor,
                scalarProviders, metadataStrategy);
        for (var initializer : initializers) {
            try {
                initializer.initialize(client);
            } catch (Exception ex) {
                throw new ExecutionException("Failed to initialize reactive SQL client", ex);
            }
        }
        return client;
    }

    /** Settings shared by the root client and its connection-bound views. */
    static final class Options {
        final TriggerType triggerType;
        final JsonCodec<?> binLogJsonCodec;
        final Map<ImmutableProp, BinLogPropReader> binLogPropReaders;
        final Map<Class<?>, BinLogPropReader> binLogTypeReaders;
        final String cacheDataSource;
        final ReactiveCacheFactory cacheFactory;
        final List<CacheAbandonedCallback> cacheCallbacks;
        final ReactiveTransactionCacheOperator transactionCacheOperator;
        final ReferenceFetchType defaultReferenceFetchType;
        final int offsetOptimizingThreshold;
        final boolean reverseSortOptimizationEnabled;
        final int maxJoinFetchDepth;
        final int defaultBatchSize;
        final int defaultListBatchSize;
        final boolean inListPaddingEnabled;
        final boolean expandedInListPaddingEnabled;
        final AopProxyProvider aopProxyProvider;
        final ReactiveUserIdGeneratorProvider userIdGeneratorProvider;
        final Map<Class<?>, IdGenerator> idGeneratorMap;
        final ReactiveLogicalDeletedValueGeneratorProvider logicalDeletedValueGeneratorProvider;
        final ZoneId zoneId;
        final SqlFormatter sqlFormatter;
        final boolean sqlLoggingEnabled;
        final List<String> executorContextPrefixes;
        final boolean mutationTransactionRequired;
        final boolean defaultTypeChangeAllowed;
        final ReactiveConnectionManager slaveConnectionManager;
        final boolean defaultSaveReturningEnabled;
        final boolean defaultSaveResultReadsAllProperties;
        final boolean constraintViolationTranslatable;
        final boolean defaultDissociationActionCheckable;
        final boolean dissociationLogicalDeleteEnabled;
        final int maxCommandJoinCount;
        final IdOnlyTargetCheckingLevel idOnlyTargetCheckingLevel;
        final DraftPreProcessorManager draftPreProcessors;
        final DraftInterceptorManager draftInterceptors;
        final ReactiveExceptionTranslator<Exception> exceptionTranslator;
        final ReactiveTransientResolverProvider transientResolverProvider;
        final boolean targetTransferable;

        @SuppressWarnings("deprecation")
        private Options(ReactiveJSqlClientBuilder builder) {
            triggerType = builder.triggerType != null ? builder.triggerType : TriggerType.TRANSACTION_ONLY;
            var codec = builder.binLogJsonCodec != null ? builder.binLogJsonCodec : builder.jsonCodec;
            binLogJsonCodec = codec != null ? codec : new DeferredJsonCodec();
            binLogPropReaders = Map.copyOf(builder.binLogPropReaders);
            binLogTypeReaders = Map.copyOf(builder.binLogTypeReaders);
            transactionCacheOperator = builder.transactionCacheOperator;
            cacheFactory = builder.cacheFactory;
            cacheCallbacks = List.copyOf(builder.cacheCallbacks);
            cacheDataSource = builder.cacheDataSource != null ? builder.cacheDataSource
                    : transactionCacheOperator != null ? transactionCacheOperator.getDataSource() : "<default>";
            if (transactionCacheOperator != null && !cacheDataSource.equals(transactionCacheOperator.getDataSource())) {
                throw new IllegalArgumentException(
                        "The cache factory and transaction cache operator must use the same data source");
            }
            defaultReferenceFetchType = builder.defaultReferenceFetchType;
            offsetOptimizingThreshold = builder.offsetOptimizingThreshold;
            reverseSortOptimizationEnabled = builder.reverseSortOptimizationEnabled;
            maxJoinFetchDepth = builder.maxJoinFetchDepth;
            defaultBatchSize = builder.defaultBatchSize;
            defaultListBatchSize = builder.defaultListBatchSize;
            inListPaddingEnabled = builder.inListPaddingEnabled;
            expandedInListPaddingEnabled = builder.expandedInListPaddingEnabled;
            userIdGeneratorProvider = builder.userIdGeneratorProvider;
            idGeneratorMap = new HashMap<>(builder.idGeneratorMap);
            logicalDeletedValueGeneratorProvider = builder.logicalDeletedValueGeneratorProvider;
            zoneId = builder.zoneId != null ? builder.zoneId : ZoneId.systemDefault();
            sqlFormatter = builder.sqlFormatter;
            sqlLoggingEnabled = builder.sqlLoggingEnabled;
            executorContextPrefixes = builder.executorContextPrefixes;
            mutationTransactionRequired = builder.mutationTransactionRequired;
            defaultTypeChangeAllowed = builder.defaultTypeChangeAllowed;
            slaveConnectionManager = builder.slaveConnectionManager;
            defaultSaveReturningEnabled = builder.defaultSaveReturningEnabled;
            defaultSaveResultReadsAllProperties = builder.defaultSaveResultReadsAllProperties;
            constraintViolationTranslatable = builder.constraintViolationTranslatable;
            defaultDissociationActionCheckable = builder.defaultDissociationActionCheckable;
            dissociationLogicalDeleteEnabled = builder.dissociationLogicalDeleteEnabled;
            maxCommandJoinCount = builder.maxCommandJoinCount;
            idOnlyTargetCheckingLevel = builder.idOnlyTargetCheckingLevel;
            aopProxyProvider = builder.aopProxyProvider;
            draftPreProcessors = builder.draftPreProcessors.isEmpty() ? null
                    : new DraftPreProcessorManager(builder.draftPreProcessors, aopProxyProvider);
            draftInterceptors = builder.draftInterceptors.isEmpty() ? null
                    : new DraftInterceptorManager(builder.draftInterceptors, aopProxyProvider);
            exceptionTranslator = ReactiveExceptionTranslator.of(builder.exceptionTranslators, aopProxyProvider);
            transientResolverProvider = builder.transientResolverProvider;
            targetTransferable = builder.targetTransferable;
        }
    }
}
