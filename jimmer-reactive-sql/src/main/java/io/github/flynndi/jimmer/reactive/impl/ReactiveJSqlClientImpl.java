package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.*;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.GeneratorManager;
import org.babyfish.jimmer.sql.ScalarProviderManager;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.MutableSubQueryImpl;
import org.babyfish.jimmer.sql.ast.query.MutableRootQuery;
import org.babyfish.jimmer.sql.ast.query.MutableSubQuery;
import org.babyfish.jimmer.sql.ast.table.AssociationTable;
import org.babyfish.jimmer.sql.ast.table.TableEx;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.event.EntityListener;
import org.babyfish.jimmer.sql.fetcher.DtoMetadata;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.filter.*;
import org.babyfish.jimmer.sql.filter.impl.FilterManager;
import org.babyfish.jimmer.sql.filter.impl.LogicalDeletedFilterProvider;
import org.babyfish.jimmer.sql.meta.*;
import org.babyfish.jimmer.sql.runtime.*;

import java.time.ZoneId;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

final class ReactiveJSqlClientImpl implements ReactiveJSqlClientImplementor {

    private final Metadata metadata;
    private final ReaderManager readers;
    private final QueryExecution execution;
    private final ReactiveEntities entities;

    ReactiveJSqlClientImpl(
            Dialect dialect, EntityManager entityManager, Collection<Filter<?>> filters,
            ReactiveJSqlClientBuilder.Options options,
            ReactiveConnectionManager manager, ReactiveExecutor executor,
            ScalarProviderManager scalarProviders, MetadataStrategy metadataStrategy
    ) {
        metadata = new Metadata(dialect, entityManager, filters, options, scalarProviders, metadataStrategy);
        readers = new ReaderManager(this);
        execution = new QueryExecution(this, manager, executor, null);
        entities = new ReactiveEntitiesImpl(execution);
    }

    private ReactiveJSqlClientImpl(ReactiveJSqlClientImpl source, QueryExecution.Binding scope) {
        metadata = source.metadata;
        readers = source.readers;
        execution = new QueryExecution(this, source.execution.manager(), source.execution.executor(), scope);
        entities = new ReactiveEntitiesImpl(execution);
    }

    @Override
    public <T extends TableProxy<?>> ReactiveMutableRootQuery<T> createQuery(T table) {
        return new ReactiveMutableRootQueryImpl<>(execution, MutableRootQueryImpl.forTable(this, table));
    }

    @Override
    public <R> CompletionStage<List<R>> executeQuery(
            ImmutableType type, Function<MutableRootQuery<?>, Selection<R>> block
    ) {
        var query = new MutableRootQueryImpl<>(this, type, ExecutionPurpose.QUERY, FilterLevel.DEFAULT);
        return execution.execute(query.select(block.apply(query)));
    }

    @Override
    public <T extends TableProxy<?>> ReactiveMutableUpdate<T> createUpdate(T table) {
        return new ReactiveMutableUpdateImpl<>(execution, table);
    }

    @Override
    public <T extends TableProxy<?>> ReactiveMutableDelete<T> createDelete(T table) {
        return new ReactiveMutableDeleteImpl<>(execution, table);
    }

    @Override
    public ReactiveTriggers getTriggers() {
        return metadata.triggers;
    }

    @Override
    public List<EntityListener<ImmutableSpi>> getEntityListeners(ImmutableType type) {
        return metadata.triggers.listeners(type);
    }

    @Override
    public ReactiveEntities getEntities() {
        return entities;
    }

    @Override
    public <R> CompletionStage<R> withConnection(
            ReactiveConnection connection, Function<ReactiveJSqlClient, CompletionStage<R>> work
    ) {
        Objects.requireNonNull(connection, "connection");
        Objects.requireNonNull(work, "work");
        return execution.onConnection(connection, statements -> {
            if (execution.binding() != null) {
                execution.binding().get();
            }
            var scope = new QueryExecution.Binding(statements.connection(), statements.cancelled());
            try {
                var bound = new ReactiveJSqlClientImpl(this, scope);
                return work.apply(bound).whenComplete((value, error) -> scope.close());
            } catch (RuntimeException | Error failure) {
                scope.close();
                throw failure;
            }
        });
    }

    @Override
    public MutableSubQuery createSubQuery(TableProxy<?> table) {
        return new MutableSubQueryImpl(this, table);
    }

    @Override
    public <SE, ST extends TableEx<SE>, TE, TT extends TableEx<TE>>
    MutableSubQuery createAssociationSubQuery(AssociationTable<SE, ST, TE, TT> table) {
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
        return metadata.filterManager;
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
        private final ReactiveJSqlClientBuilder.Options options;
        private final FilterManager filterManager;
        private final ScalarProviderManager scalarProviders;
        private final MetadataStrategy metadataStrategy;
        private final GeneratorManager generators;
        private final ReactiveTriggersImpl triggers = new ReactiveTriggersImpl();

        Metadata(
                Dialect dialect, EntityManager entityManager, Collection<Filter<?>> filters,
                ReactiveJSqlClientBuilder.Options options, ScalarProviderManager scalarProviders, MetadataStrategy metadataStrategy
        ) {
            this.dialect = dialect;
            this.entityManager = entityManager != null ? entityManager : EntityManager.fromResources(null, null);
            this.options = options;
            this.scalarProviders = scalarProviders;
            this.metadataStrategy = metadataStrategy;
            this.entityManager.validate(metadataStrategy);
            filterManager = new FilterManager(
                    new LogicalDeletedFilterProvider(options.logicalDeletedBehavior, Map.of(), Map.of(), ""),
                    List.copyOf(filters), Set.of()
            );
            filterManager.validateAssociations(this.entityManager, "");
            generators = new GeneratorManager(metadataStrategy);
        }
    }
}
