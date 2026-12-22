// Jimmer Reactive: Adapt Jimmer base queries and insert-select factories to the reactive client.
package io.github.flynndi.jimmer.reactive.impl;

import static java.util.concurrent.CompletableFuture.completedFuture;

import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;

import org.babyfish.jimmer.impl.util.PropCache;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.DraftPreProcessor;
import org.babyfish.jimmer.sql.GeneratorManager;
import org.babyfish.jimmer.sql.JoinType;
import org.babyfish.jimmer.sql.ScalarProviderManager;
import org.babyfish.jimmer.sql.Transient;
import org.babyfish.jimmer.sql.association.meta.AssociationType;
import org.babyfish.jimmer.sql.ast.impl.base.BaseTableProxies;
import org.babyfish.jimmer.sql.ast.impl.base.BaseTableSymbols;
import org.babyfish.jimmer.sql.ast.impl.mutation.MutationQuerySupport;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableBaseQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRecursiveBaseQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.MutableSubQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.table.JWeakJoinLambdaFactory;
import org.babyfish.jimmer.sql.ast.impl.table.WeakJoinHandle;
import org.babyfish.jimmer.sql.ast.impl.table.WeakJoinLambda;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.query.MutableBaseQuery;
import org.babyfish.jimmer.sql.ast.query.MutableRecursiveBaseQuery;
import org.babyfish.jimmer.sql.ast.query.MutableRootQuery;
import org.babyfish.jimmer.sql.ast.query.MutableSubQuery;
import org.babyfish.jimmer.sql.ast.table.AssociationTable;
import org.babyfish.jimmer.sql.ast.table.BaseTable;
import org.babyfish.jimmer.sql.ast.table.RecursiveRef;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.ast.table.TableEx;
import org.babyfish.jimmer.sql.ast.table.WeakJoin;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.event.TriggerType;
import org.babyfish.jimmer.sql.event.binlog.BinLog;
import org.babyfish.jimmer.sql.event.binlog.impl.BinLogImpl;
import org.babyfish.jimmer.sql.fetcher.DtoMetadata;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.filter.FilterConfig;
import org.babyfish.jimmer.sql.filter.Filters;
import org.babyfish.jimmer.sql.filter.impl.FilterManager;
import org.babyfish.jimmer.sql.meta.*;
import org.babyfish.jimmer.sql.runtime.*;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCaches;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;

final class ReactiveJSqlClientImpl implements ReactiveJSqlClientImplementor {

    private final PropCache<ReactiveTransientResolver<?, ?>> resolvers;
    private final TransientValues.Path resolving;
    private final Metadata metadata;
    private final FilterManager filterManager;
    private final ReaderManager readers;
    private final BinLog binLog;
    private final QueryExecution execution;
    private final ReactiveEntities entities;
    private final ReactiveTriggersImpl transactionTriggers;

    ReactiveJSqlClientImpl(
            Dialect dialect, EntityManager entityManager, FilterManager filterManager,
            ReactiveJSqlClientBuilder.Options options,
            ReactiveConnectionManager manager, ReactiveExecutor executor,
            ScalarProviderManager scalarProviders, MetadataStrategy metadataStrategy) {
        resolving = null;
        resolvers = new PropCache<>(prop -> {
            var annotation = prop.getAnnotation(Transient.class);
            var provider = options.transientResolverProvider;
            try {
                if (!annotation.ref().isEmpty()) {
                    return Objects.requireNonNull(provider.get(annotation.ref(), this), "No resolver for " + prop);
                }
                @SuppressWarnings("unchecked")
                var type = (Class<? extends ReactiveTransientResolver<?, ?>>) annotation.value()
                        .asSubclass(ReactiveTransientResolver.class);
                return Objects.requireNonNull(provider.get(type, this), "No resolver for " + prop);
            } catch (Exception ex) {
                throw new IllegalArgumentException("Cannot obtain a reactive transient resolver for " + prop, ex);
            }
        });
        this.filterManager = filterManager;
        metadata = new Metadata(this, dialect, entityManager, options, scalarProviders, metadataStrategy);
        filterManager.validateAssociations(metadata.entityManager, "");
        readers = new ReaderManager(this);
        binLog = metadata.triggers.isTransaction() ? null
                : new BinLogImpl(
                        this, options.binLogJsonCodec, options.binLogPropReaders, options.binLogTypeReaders, metadata.triggers);
        transactionTriggers = metadata.transactionTriggers;
        execution = new QueryExecution(this, manager, executor, null);
        entities = new ReactiveEntitiesImpl(execution);
    }

    private ReactiveJSqlClientImpl(
            ReactiveJSqlClientImpl source, FilterManager filterManager, ReactiveConnectionManager manager,
            QueryExecution.Binding scope, TransientValues.Path resolving) {
        this.filterManager = filterManager;
        this.resolving = resolving;
        resolvers = source.resolvers;
        metadata = source.metadata;
        readers = source.readers;
        binLog = source.binLog;
        transactionTriggers = manager == source.execution.manager() || metadata.transactionTriggers == null
                ? source.transactionTriggers
                : new ReactiveTriggersImpl(metadata.transactionTriggers, manager, null);
        execution = new QueryExecution(this, manager, source.execution.executor(), scope);
        entities = new ReactiveEntitiesImpl(execution);
    }

    @Override
    public <T extends TableProxy<?>> ReactiveMutableRootQuery<T> createQuery(T table) {
        return new ReactiveMutableRootQueryImpl<>(execution, MutableRootQueryImpl.forTable(this, table));
    }

    @Override
    public <R> R createQuery(
            ImmutableType type, BiFunction<MutableRootQuery<?>, ReactiveMutableRootQuery<?>, R> block) {
        var query = new MutableRootQueryImpl<>(this, type, ExecutionPurpose.QUERY, FilterLevel.DEFAULT);
        return block.apply(query, new ReactiveMutableRootQueryImpl<>(execution, query));
    }

    @Override
    public <SE, ST extends Table<SE>, TE, TT extends Table<TE>> ReactiveMutableRootQuery<AssociationTable<SE, ST, TE, TT>> createQuery(
            AssociationTable<SE, ST, TE, TT> table) {
        if (!(table instanceof TableProxy<?>)) {
            throw new IllegalArgumentException("The argument \"table\" must be proxy");
        }
        return new ReactiveMutableRootQueryImpl<>(execution, new MutableRootQueryImpl<>(
                this, (TableProxy<?>) table, ExecutionPurpose.QUERY, FilterLevel.DEFAULT));
    }

    @Override
    public <T extends BaseTable> ReactiveMutableRootQuery<T> createQuery(T baseTable) {
        return new ReactiveMutableRootQueryImpl<>(execution, new MutableRootQueryImpl<>(
                this, baseTable, ExecutionPurpose.QUERY, FilterLevel.DEFAULT));
    }

    @Override
    public MutableBaseQuery createBaseQuery() {
        return new MutableBaseQueryImpl(this);
    }

    @Override
    public MutableBaseQuery createBaseQuery(TableProxy<?> table) {
        return new MutableBaseQueryImpl(this, table);
    }

    @Override
    public MutableBaseQuery createBaseQuery(AssociationTable<?, ?, ?, ?> table) {
        if (!(table instanceof TableProxy<?>)) {
            throw new IllegalArgumentException("The association table must be a table proxy");
        }
        return new MutableBaseQueryImpl(this, (TableProxy<?>) table);
    }

    @Override
    public MutableBaseQuery createBaseQuery(BaseTable table) {
        return new MutableBaseQueryImpl(this, table);
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T extends TableProxy<?>, R extends TableLike<?>> MutableRecursiveBaseQuery<R> createBaseQuery(
            T table,
            RecursiveRef<R> recursiveRef,
            WeakJoin<T, R> weakJoinLambda) {
        WeakJoinLambda lambda = JWeakJoinLambdaFactory.get(weakJoinLambda);
        WeakJoinHandle handle = WeakJoinHandle.of(
                lambda,
                true,
                true,
                (WeakJoin<TableLike<?>, TableLike<?>>) (WeakJoin<?, ?>) weakJoinLambda);
        R recursiveTable = BaseTableProxies.wrap(
                BaseTableSymbols.of(recursiveRef, table, handle, JoinType.INNER));
        return new MutableRecursiveBaseQueryImpl<>(this, table, recursiveTable);
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T extends TableProxy<?>, R extends TableLike<?>> MutableRecursiveBaseQuery<R> createBaseQuery(
            T table,
            RecursiveRef<R> recursiveRef,
            Class<? extends WeakJoin<T, R>> weakJoinType) {
        WeakJoinHandle handle = WeakJoinHandle.of(weakJoinType);
        R recursiveTable = BaseTableProxies.wrap(
                BaseTableSymbols.of(recursiveRef, table, handle, JoinType.INNER));
        return new MutableRecursiveBaseQueryImpl<>(this, table, recursiveTable);
    }

    @Override
    public <S extends TableLike<?>> ReactiveMutableInsert<S> createInsert(TableProxy<?> target, S source) {
        return new ReactiveMutableInsertImpl<>(execution, target, source);
    }

    @Override
    public <S extends TableLike<?>> ReactiveMutableInsert<S> createInsert(
            AssociationTable<?, ?, ?, ?> target,
            S source) {
        if (!(target instanceof TableProxy<?>)) {
            throw new IllegalArgumentException("The association target must be a table proxy");
        }
        return new ReactiveMutableInsertImpl<>(execution, (TableProxy<?>) target, source);
    }

    @Override
    public <S extends TableLike<?>> ReactiveMutableUpsert<S> createUpsert(TableProxy<?> target, S source) {
        return new ReactiveMutableUpsertImpl<>(execution, target, source);
    }

    @Override
    public <T extends TableProxy<?>> ReactiveMutableUpdate<T> createUpdate(T table) {
        return new ReactiveMutableUpdateImpl<>(execution, MutationQuerySupport.query(this, table, ExecutionPurpose.UPDATE));
    }

    @Override
    public <T extends TableProxy<?>> ReactiveMutableDelete<T> createDelete(T table) {
        var query = MutationQuerySupport.query(this, table, ExecutionPurpose.delete(QueryReason.NONE));
        return new ReactiveMutableDeleteImpl<>(execution, query);
    }

    @Override
    public CompletionStage<Integer> executeUpdate(
            ImmutableType type, BiConsumer<MutableRootQuery<?>, ReactiveMutableUpdate<?>> block) {
        var query = MutationQuerySupport.query(this, type, ExecutionPurpose.UPDATE);
        var update = new ReactiveMutableUpdateImpl<>(execution, query);
        block.accept(query, update);
        return update.execute();
    }

    @Override
    public CompletionStage<Integer> executeDelete(
            ImmutableType type, BiConsumer<MutableRootQuery<?>, ReactiveMutableDelete<?>> block) {
        var query = MutationQuerySupport.query(this, type, ExecutionPurpose.delete(QueryReason.NONE));
        var delete = new ReactiveMutableDeleteImpl<>(execution, query);
        block.accept(query, delete);
        return delete.execute();
    }

    @Override
    public ReactiveCaches getCaches() {
        return metadata.caches;
    }

    @Override
    public ReactiveTransactionCacheOperator getTransactionCacheOperator() {
        return metadata.options.transactionCacheOperator;
    }

    @Override
    public boolean hasDraftPreProcessors() {
        return metadata.options.draftPreProcessors != null;
    }

    @Override
    public DraftPreProcessor<?> getDraftPreProcessor(ImmutableType type) {
        return hasDraftPreProcessors() ? metadata.options.draftPreProcessors.get(type) : null;
    }

    @Override
    public DraftInterceptor<?, ?> getDraftInterceptor(ImmutableType type) {
        var manager = metadata.options.draftInterceptors;
        return manager != null ? manager.get(type) : null;
    }

    @Override
    public ReactiveExceptionTranslator<Exception> getExceptionTranslator() {
        return metadata.options.exceptionTranslator;
    }

    @Override
    public TriggerType getTriggerType() {
        return metadata.options.triggerType;
    }

    @Override
    public ReactiveTriggers getTriggers(boolean transaction) {
        if (!transaction && !metadata.triggers.isTransaction())
            return metadata.triggers;
        if (transactionTriggers == null) {
            throw new IllegalStateException("Transaction triggers are disabled for this SQL client");
        }
        return transactionTriggers;
    }

    @Override
    public BinLog getBinLog() {
        if (binLog == null)
            throw new IllegalStateException("Binlog events are disabled for this SQL client");
        return binLog;
    }

    @Override
    public boolean hasTransactionListeners(ImmutableType type) {
        return metadata.transactionTriggers != null && metadata.transactionTriggers.hasEntityListeners(type);
    }

    @Override
    public boolean hasTransactionListeners(ImmutableProp prop) {
        return metadata.transactionTriggers != null && metadata.transactionTriggers.hasAssociationListeners(prop);
    }

    @Override
    public ReactiveAssociations getAssociations(AssociationType associationType) {
        return new ReactiveAssociationsImpl(execution, associationType);
    }

    @Override
    public ReactiveEntities getEntities() {
        return entities;
    }

    static QueryExecution executionOf(ReactiveJSqlClientImplementor client) {
        return ((ReactiveJSqlClientImpl) client).execution;
    }

    @Override
    public ReactiveJSqlClientImplementor withConnectionManager(ReactiveConnectionManager manager) {
        Objects.requireNonNull(manager, "manager");
        return new ReactiveJSqlClientImpl(this, filterManager, manager, execution.binding(), resolving);
    }

    @Override
    public <R> CompletionStage<R> withConnection(
            ReactiveConnection connection, Function<ReactiveJSqlClient, CompletionStage<R>> work) {
        Objects.requireNonNull(connection, "connection");
        Objects.requireNonNull(work, "work");
        var active = new AtomicReference<QueryExecution.Binding>();
        var result = execution.onConnection(connection, statements -> {
            if (execution.binding() != null)
                execution.binding().get();
            var scope = new QueryExecution.Binding(statements.connection(), statements.cancelled());
            active.set(scope);
            return withBinding(scope, resolving, work);
        });
        // Cancelling the exposed future does not interrupt the manager's cleanup chain.
        // Signal a paused stream even when no new row or request will arrive.
        result.whenComplete((value, error) -> {
            var scope = active.get();
            if (error instanceof CancellationException && scope != null)
                scope.cancelStreams();
        });
        return result;
    }

    private <R> CompletionStage<R> withBinding(
            QueryExecution.Binding scope, TransientValues.Path path,
            Function<ReactiveJSqlClient, CompletionStage<R>> work) {
        try {
            var bound = new ReactiveJSqlClientImpl(this, filterManager, execution.manager(), scope, path);
            var result = work.apply(bound);
            return result.handle((value, error) -> scope.close(result)).thenCompose(Function.identity());
        } catch (RuntimeException | Error failure) {
            return scope.close(CompletableFuture.failedFuture(failure));
        }
    }

    @Override
    public CompletionStage<Map<Object, Object>> resolveTransient(
            Field field, List<Object> ids, ReactiveConnection connection, BooleanSupplier cancelled, boolean cacheable) {
        var prop = field.getProp();
        var resolver = resolvers.get(prop);
        var cache = cacheable ? ReactiveCacheLoader.resolver(this, cancelled, field, resolver) : null;
        Function<List<Object>, CompletionStage<Map<Object, Object>>> load = missing -> {
            var path = new TransientValues.Path(resolving, resolver, Set.copyOf(missing));
            return withBinding(new QueryExecution.Binding(connection, cancelled), path,
                    bound -> TransientValues.resolve(resolver, missing, bound, cancelled));
        };
        var resolved = cache == null ? load.apply(ids) : cache.load(ids, load);
        return resolved.thenCompose(values -> {
            if (cancelled.getAsBoolean())
                throw new CancellationException();
            if (!prop.isAssociation(TargetLevel.ENTITY)) {
                return completedFuture(values);
            }
            return withBinding(new QueryExecution.Binding(connection, cancelled), resolving,
                    bound -> TransientValues.fetch(field, values, bound));
        });
    }

    @Override
    public MutableSubQuery createSubQuery(TableProxy<?> table) {
        return new MutableSubQueryImpl(this, table);
    }

    @Override
    public <SE, ST extends TableEx<SE>, TE, TT extends TableEx<TE>> MutableSubQuery createAssociationSubQuery(
            AssociationTable<SE, ST, TE, TT> table) {
        if (!(table instanceof TableProxy<?>)) {
            throw new IllegalArgumentException("The argument \"table\" must be proxy");
        }
        return new MutableSubQueryImpl(this, (TableProxy<?>) table);
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T, S> ScalarProvider<T, S> getScalarProvider(Class<T> scalarType) {
        return (ScalarProvider<T, S>) metadata.scalarProviders.getProvider(scalarType);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T, S> ScalarProvider<T, S> getScalarProvider(ImmutableProp prop) {
        return (ScalarProvider<T, S>) metadata.scalarProviders.getProvider(prop);
    }

    @Override
    public Reader<?> getReader(Class<?> type) {
        return readers.reader(type);
    }

    @Override
    public Reader<?> getReader(ImmutableType type) {
        return readers.reader(type);
    }

    @Override
    public Reader<?> getReader(ImmutableProp prop) {
        return readers.reader(prop);
    }

    @Override
    public Reader<?> getViewReader(DtoMetadata<?, ?> metadata) {
        return readers.viewReader(metadata);
    }

    @Override
    public Dialect getDialect() {
        return metadata.dialect;
    }

    @Override
    public EntityManager getEntityManager() {
        return metadata.entityManager;
    }

    @Override
    public MetadataStrategy getMetadataStrategy() {
        return metadata.metadataStrategy;
    }

    @Override
    public GeneratorContext getGeneratorContext() {
        return metadata.generators;
    }

    @Override
    public Filters getFilters() {
        return filterManager;
    }

    @Override
    public ReactiveJSqlClientImplementor filters(Consumer<FilterConfig> block) {
        if (block == null) {
            throw new IllegalArgumentException("block cannot be null");
        }
        var config = new FilterConfig(filterManager);
        block.accept(config);
        var derived = config.getFilterManager();
        if (derived == filterManager) {
            return this;
        }
        return new ReactiveJSqlClientImpl(this, derived, execution.manager(), execution.binding(), resolving);
    }

    @Override
    public ReferenceFetchType getDefaultReferenceFetchType() {
        return metadata.options.defaultReferenceFetchType;
    }

    @Override
    public SqlFormatter getSqlFormatter() {
        return metadata.options.sqlFormatter;
    }

    @Override
    public boolean isSqlLoggingEnabled() {
        return metadata.options.sqlLoggingEnabled;
    }

    @Override
    public List<String> getExecutorContextPrefixes() {
        return metadata.options.executorContextPrefixes;
    }

    @Override
    public ZoneId getZoneId() {
        return metadata.options.zoneId;
    }

    @Override
    public int getMaxJoinFetchDepth() {
        return metadata.options.maxJoinFetchDepth;
    }

    @Override
    public int getDefaultBatchSize() {
        return metadata.options.defaultBatchSize;
    }

    @Override
    public int getDefaultListBatchSize() {
        return metadata.options.defaultListBatchSize;
    }

    @Override
    public int getOffsetOptimizingThreshold() {
        return metadata.options.offsetOptimizingThreshold;
    }

    @Override
    public boolean isDefaultTypeChangeAllowed() {
        return metadata.options.defaultTypeChangeAllowed;
    }

    @Override
    public ReactiveConnectionManager getSlaveConnectionManager() {
        return metadata.options.slaveConnectionManager;
    }

    @Override
    public boolean isMutationTransactionRequired() {
        return metadata.options.mutationTransactionRequired;
    }

    @Override
    public boolean isDefaultDissociationActionCheckable() {
        return metadata.options.defaultDissociationActionCheckable;
    }

    @Override
    public boolean isDissociationLogicalDeleteEnabled() {
        return metadata.options.dissociationLogicalDeleteEnabled;
    }

    @Override
    public int getMaxCommandJoinCount() {
        return metadata.options.maxCommandJoinCount;
    }

    @Override
    public IdOnlyTargetCheckingLevel getIdOnlyTargetCheckingLevel() {
        return metadata.options.idOnlyTargetCheckingLevel;
    }

    @Override
    public boolean isTargetTransferable() {
        return metadata.options.targetTransferable;
    }

    @Override
    public boolean isDefaultSaveReturningEnabled() {
        return metadata.options.defaultSaveReturningEnabled;
    }

    @Override
    public boolean isDefaultSaveResultReadsAllProperties() {
        return metadata.options.defaultSaveResultReadsAllProperties;
    }

    @Override
    public boolean isConstraintViolationTranslatable() {
        return metadata.options.constraintViolationTranslatable;
    }

    @Override
    public boolean isReverseSortOptimizationEnabled() {
        return metadata.options.reverseSortOptimizationEnabled;
    }

    @Override
    public boolean isInListPaddingEnabled() {
        return metadata.options.inListPaddingEnabled;
    }

    @Override
    public boolean isExpandedInListPaddingEnabled() {
        return metadata.options.expandedInListPaddingEnabled;
    }

    @Override
    public String getMicroServiceName() {
        return "";
    }

    private static final class Metadata {

        private final Dialect dialect;
        private final EntityManager entityManager;
        private final ReactiveCaches caches;
        private final ReactiveJSqlClientBuilder.Options options;
        private final ScalarProviderManager scalarProviders;
        private final MetadataStrategy metadataStrategy;
        private final GeneratorManager generators;
        private final ReactiveTriggersImpl triggers;
        private final ReactiveTriggersImpl transactionTriggers;

        @SuppressWarnings("deprecation")
        Metadata(
                ReactiveJSqlClientImpl rootClient, Dialect dialect, EntityManager entityManager,
                ReactiveJSqlClientBuilder.Options options, ScalarProviderManager scalarProviders,
                MetadataStrategy metadataStrategy) {
            this.dialect = dialect;
            this.entityManager = entityManager != null ? entityManager : EntityManager.fromResources(null, null);
            this.options = options;
            transactionTriggers = options.triggerType == TriggerType.BINLOG_ONLY ? null : new ReactiveTriggersImpl(true);
            triggers = options.triggerType == TriggerType.TRANSACTION_ONLY ? transactionTriggers
                    : new ReactiveTriggersImpl(false);
            this.scalarProviders = scalarProviders;
            this.metadataStrategy = metadataStrategy;
            this.entityManager.validate(metadataStrategy);
            caches = new ReactiveCaches(options.cacheDataSource, this.entityManager, rootClient.getMicroServiceName(),
                    rootClient.filterManager, options.cacheFactory, options.cacheCallbacks);
            generators = new GeneratorManager(
                    metadataStrategy, rootClient, options.idGeneratorMap,
                    options.userIdGeneratorProvider, options.logicalDeletedValueGeneratorProvider, options.aopProxyProvider);
        }
    }
}
