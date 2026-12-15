// Jimmer Reactive: Adapt Jimmer base queries and insert-select factories to the reactive client.
package io.github.flynndi.jimmer.reactive;

import java.time.ZoneId;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.Function;

import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TypedProp;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.DraftPreProcessor;
import org.babyfish.jimmer.sql.EnumType;
import org.babyfish.jimmer.sql.association.meta.AssociationType;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.BatchSaveResult;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.ast.mutation.DeleteResult;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.ast.query.MutableBaseQuery;
import org.babyfish.jimmer.sql.ast.query.MutableRecursiveBaseQuery;
import org.babyfish.jimmer.sql.ast.query.MutableSubQuery;
import org.babyfish.jimmer.sql.ast.table.AssociationTable;
import org.babyfish.jimmer.sql.ast.table.BaseTable;
import org.babyfish.jimmer.sql.ast.table.RecursiveRef;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.ast.table.WeakJoin;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.cache.CacheAbandonedCallback;
import org.babyfish.jimmer.sql.di.AopProxyProvider;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.event.TriggerType;
import org.babyfish.jimmer.sql.event.binlog.BinLog;
import org.babyfish.jimmer.sql.event.binlog.BinLogPropReader;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterConfig;
import org.babyfish.jimmer.sql.filter.Filters;
import org.babyfish.jimmer.sql.meta.DatabaseNamingStrategy;
import org.babyfish.jimmer.sql.meta.DatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.meta.IdGenerator;
import org.babyfish.jimmer.sql.meta.MetaStringResolver;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.IdOnlyTargetCheckingLevel;
import org.babyfish.jimmer.sql.runtime.LogicalDeletedBehavior;
import org.babyfish.jimmer.sql.runtime.PropScalarProviderFactory;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCaches;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.di.ReactiveLogicalDeletedValueGeneratorProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveTransientResolverProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.github.flynndi.jimmer.reactive.impl.ReactiveJSqlClientBuilder;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveInitializer;

/** Java entry point for asynchronous queries and entity operations. */
public interface ReactiveJSqlClient {

    static Builder newBuilder() {
        return new ReactiveJSqlClientBuilder();
    }

    <T extends TableProxy<?>> ReactiveMutableRootQuery<T> createQuery(T table);

    <SE, ST extends Table<SE>, TE, TT extends Table<TE>> ReactiveMutableRootQuery<AssociationTable<SE, ST, TE, TT>> createQuery(
            AssociationTable<SE, ST, TE, TT> table);

    <T extends BaseTable> ReactiveMutableRootQuery<T> createQuery(T baseTable);

    MutableBaseQuery createBaseQuery();

    MutableBaseQuery createBaseQuery(TableProxy<?> table);

    MutableBaseQuery createBaseQuery(AssociationTable<?, ?, ?, ?> table);

    MutableBaseQuery createBaseQuery(BaseTable table);

    <T extends TableProxy<?>, R extends TableLike<?>> MutableRecursiveBaseQuery<R> createBaseQuery(
            T table,
            RecursiveRef<R> recursiveRef,
            WeakJoin<T, R> weakJoinLambda);

    <T extends TableProxy<?>, R extends TableLike<?>> MutableRecursiveBaseQuery<R> createBaseQuery(
            T table,
            RecursiveRef<R> recursiveRef,
            Class<? extends WeakJoin<T, R>> weakJoinType);

    <S extends TableLike<?>> ReactiveMutableInsert<S> createInsert(TableProxy<?> target, S source);

    <S extends TableLike<?>> ReactiveMutableInsert<S> createInsert(AssociationTable<?, ?, ?, ?> target, S source);

    <S extends TableLike<?>> ReactiveMutableUpsert<S> createUpsert(TableProxy<?> target, S source);

    <T extends TableProxy<?>> ReactiveMutableUpdate<T> createUpdate(T table);

    <T extends TableProxy<?>> ReactiveMutableDelete<T> createDelete(T table);

    TriggerType getTriggerType();

    /** The external source when enabled, otherwise the transaction source. */
    default ReactiveTriggers getTriggers() {
        return getTriggers(false);
    }

    ReactiveTriggers getTriggers(boolean transaction);

    /** Accept externally captured changes when BINLOG_ONLY or BOTH is selected. */
    BinLog getBinLog();

    ReactiveCaches getCaches();

    Filters getFilters();

    /** Derive a client with its own filter settings and the same connection scope. */
    ReactiveJSqlClient filters(Consumer<FilterConfig> block);

    MutableSubQuery createSubQuery(TableProxy<?> table);

    ReactiveEntities getEntities();

    default ReactiveAssociations getAssociations(TypedProp.Association<?, ?> prop) {
        return getAssociations(prop.unwrap());
    }

    default ReactiveAssociations getAssociations(ImmutableProp prop) {
        return getAssociations(AssociationType.of(prop));
    }

    ReactiveAssociations getAssociations(AssociationType associationType);

    default <E> CompletionStage<@Nullable E> findById(Class<E> type, Object id) {
        return getEntities().findById(type, id);
    }

    default <E> CompletionStage<@Nullable E> findById(Fetcher<E> fetcher, Object id) {
        return getEntities().findById(fetcher, id);
    }

    default <E> CompletionStage<E> findOneById(Class<E> type, Object id) {
        return getEntities().findOneById(type, id);
    }

    default <E> CompletionStage<E> findOneById(Fetcher<E> fetcher, Object id) {
        return getEntities().findOneById(fetcher, id);
    }

    default <E> CompletionStage<List<E>> findByIds(Class<E> type, Iterable<?> ids) {
        return getEntities().findByIds(type, ids);
    }

    default <E> CompletionStage<List<E>> findByIds(Fetcher<E> fetcher, Iterable<?> ids) {
        return getEntities().findByIds(fetcher, ids);
    }

    default <ID, E> CompletionStage<Map<ID, E>> findMapByIds(Class<E> type, Iterable<ID> ids) {
        return getEntities().findMapByIds(type, ids);
    }

    default <ID, E> CompletionStage<Map<ID, E>> findMapByIds(Fetcher<E> fetcher, Iterable<ID> ids) {
        return getEntities().findMapByIds(fetcher, ids);
    }

    default <E> ReactiveBatchEntitySaveCommand<E> saveEntitiesCommand(Iterable<E> entities) {
        return getEntities().saveEntitiesCommand(entities);
    }

    default <E> CompletionStage<BatchSaveResult<E>> saveEntities(Iterable<E> entities, SaveMode mode,
            AssociatedSaveMode associatedMode) {
        return getEntities().saveEntities(entities, mode, associatedMode);
    }

    default <E> ReactiveSimpleEntitySaveCommand<E> saveCommand(E entity) {
        return getEntities().saveCommand(entity);
    }

    default <E> CompletionStage<SimpleSaveResult<E>> save(E entity) {
        return getEntities().save(entity);
    }

    default <E> CompletionStage<SimpleSaveResult<E>> save(E entity, SaveMode mode, AssociatedSaveMode associatedMode) {
        return getEntities().save(entity, mode, associatedMode);
    }

    /** Bypasses user filters, including tenant filters. Use createDelete for a filtered root selection. */
    default CompletionStage<DeleteResult> deleteById(Class<?> type, Object id) {
        return getEntities().delete(type, id);
    }

    default CompletionStage<DeleteResult> deleteById(Class<?> type, Object id, DeleteMode mode) {
        return getEntities().delete(type, id, mode);
    }

    /** Bypasses user filters, including tenant filters. Use createDelete for a filtered root selection. */
    default CompletionStage<DeleteResult> deleteByIds(Class<?> type, Iterable<?> ids) {
        return getEntities().deleteAll(type, ids);
    }

    default CompletionStage<DeleteResult> deleteByIds(Class<?> type, Iterable<?> ids, DeleteMode mode) {
        return getEntities().deleteAll(type, ids, mode);
    }

    /**
     * The callback's client uses the supplied connection until its stage settles.
     * The caller retains ownership of both the transaction and the connection.
     */
    <R> CompletionStage<R> withConnection(
            ReactiveConnection connection, Function<ReactiveJSqlClient, CompletionStage<R>> work);

    interface Builder {
        int DEFAULT_BATCH_SIZE = 128;
        int DEFAULT_LIST_BATCH_SIZE = 16;

        Builder setConnectionManager(ReactiveConnectionManager manager);

        /** Optional replica for unbound, non-locking reads. Pass null to use the primary for all work. */
        Builder setSlaveConnectionManager(@Nullable ReactiveConnectionManager manager);

        Builder setExecutor(ReactiveExecutor executor);

        Builder setCacheFactory(ReactiveCacheFactory factory);

        /** Keep the data source name even when no cache factory is configured. */
        Builder setCacheFactory(String dataSource, @Nullable ReactiveCacheFactory factory);

        Builder addCacheAbandonedCallback(CacheAbandonedCallback callback);

        Builder addCacheAbandonedCallbacks(Collection<? extends CacheAbandonedCallback> callbacks);

        /** Enlist cache invalidations in each mutation's transaction. */
        Builder setTransactionCacheOperator(@Nullable ReactiveTransactionCacheOperator operator);

        /** Format generated SQL. Bound values are only substituted in diagnostic output. */
        Builder setSqlFormatter(SqlFormatter formatter);

        /** Emit SQL and bindings to the ReactiveExecutor INFO logger. Defaults to false. */
        Builder setSqlLoggingEnabled(boolean enabled);

        /** Capture matching application frames at the start of an operation for SQL logging. */
        Builder setExecutorContextPrefixes(Collection<String> prefixes);

        Builder setDialect(Dialect dialect);

        Builder setEntityManager(EntityManager entityManager);

        /** Override model ID generation for entities without a more specific override. */
        Builder setIdGenerator(@Nullable IdGenerator idGenerator);

        Builder setIdGenerator(@Nullable Class<?> entityType, @Nullable IdGenerator idGenerator);

        Builder setUserIdGeneratorProvider(ReactiveUserIdGeneratorProvider provider);

        Builder setLogicalDeletedValueGeneratorProvider(ReactiveLogicalDeletedValueGeneratorProvider provider);

        Builder setTransientResolverProvider(ReactiveTransientResolverProvider provider);

        Builder setDefaultReferenceFetchType(ReferenceFetchType defaultReferenceFetchType);

        Builder setDatabaseSchemaStrategy(@Nullable DatabaseSchemaStrategy strategy);

        Builder setDatabaseNamingStrategy(@Nullable DatabaseNamingStrategy strategy);

        Builder setMetaStringResolver(@Nullable MetaStringResolver resolver);

        /** Zone used to interpret timestamps. Defaults to the system zone when the client is built. */
        Builder setZoneId(@Nullable ZoneId zoneId);

        /** Omit this option to keep transaction listeners enabled without an external source. */
        Builder setTriggerType(@Nullable TriggerType triggerType);

        Builder setDefaultBinLogJsonCodec(@Nullable JsonCodec<?> jsonCodec);

        Builder setBinLogPropReader(ImmutableProp prop, BinLogPropReader reader);

        default Builder setBinLogPropReader(TypedProp.Scalar<?, ?> prop, BinLogPropReader reader) {
            return setBinLogPropReader(prop.unwrap(), reader);
        }

        Builder setBinLogPropReader(Class<?> propType, BinLogPropReader reader);

        /** Fallback codec for serialized values and binlog parsing. */
        Builder setJsonCodec(@Nullable JsonCodec<?> jsonCodec);

        Builder setDefaultSerializedTypeJsonCodec(@Nullable JsonCodec<?> jsonCodec);

        Builder setSerializedTypeJsonCodec(@Nullable Class<?> type, @Nullable JsonCodec<?> jsonCodec);

        Builder setSerializedPropJsonCodec(ImmutableProp prop, @Nullable JsonCodec<?> jsonCodec);

        default Builder setSerializedPropJsonCodec(TypedProp<?, ?> prop, @Nullable JsonCodec<?> jsonCodec) {
            return setSerializedPropJsonCodec(prop.unwrap(), jsonCodec);
        }

        /** Handles properties annotated with @Serialized after explicit providers and factories. */
        Builder setDefaultJsonProviderCreator(@Nullable Function<ImmutableProp, ScalarProvider<?, ?>> creator);

        Builder setDefaultEnumStrategy(EnumType.@Nullable Strategy strategy);

        Builder setForeignKeyEnabledByDefault(boolean enabled);

        Builder setOffsetOptimizingThreshold(int threshold);

        Builder setReverseSortOptimizationEnabled(boolean enabled);

        /** Maximum number of nested to-one associations fetched by JOIN in one query. Defaults to 3. */
        Builder setMaxJoinFetchDepth(int maxJoinFetchDepth);

        /** Default number of keys per to-one fetch batch. A field's explicit batch size takes precedence. */
        Builder setDefaultBatchSize(int size);

        int getDefaultBatchSize();

        /** Default number of parent keys per collection fetch batch. A field's explicit batch size takes precedence. */
        Builder setDefaultListBatchSize(int size);

        int getDefaultListBatchSize();

        /** Repeat the last operand to pad SQL IN lists. Defaults to false. */
        Builder setInListPaddingEnabled(boolean enabled);

        /** Pad tuple IN predicates expanded into individual comparisons. Defaults to false. */
        Builder setExpandedInListPaddingEnabled(boolean enabled);

        /** Require an active transaction before writing. Defaults to false. */
        Builder setMutationTransactionRequired(boolean required);

        /** Allow a single-table save to replace a different concrete type with the same ID. */
        Builder setDefaultTypeChangeAllowed(boolean allowed);

        /** Prefer RETURNING for save projections. Generated IDs are retrieved even when disabled. */
        Builder setDefaultSaveReturningEnabled(boolean enabled);

        /** Re-read all columns requested by an explicit Fetcher, including values supplied by the caller. */
        Builder setDefaultSaveResultReadsAllProperties(boolean readsAllProperties);

        /** Translate constraint violations by default. Individual save commands can override this setting. */
        Builder setConstraintViolationTranslatable(boolean translatable);

        /** Check for detached children when no dissociation action is declared. Defaults to true. */
        Builder setDefaultDissociateActionCheckable(boolean checkable);

        /** Logically delete detached children when their entity type supports it. Defaults to false. */
        Builder setDissociationLogicalDeleteEnabled(boolean enabled);

        /** Maximum command subquery depth before selecting IDs to disconnect. Defaults to 2. */
        Builder setMaxCommandJoinCount(int maxCommandJoinCount);

        /** Verify ID-only association targets before saving. Defaults to NONE. */
        Builder setIdOnlyTargetCheckingLevel(IdOnlyTargetCheckingLevel checkingLevel);

        /** Allow moving existing children between owners by default. Association annotations take precedence. */
        Builder setTargetTransferable(boolean targetTransferable);

        /** Select active, deleted, or all rows for entities with a logical delete property. */
        Builder setLogicalDeletedBehavior(@Nullable LogicalDeletedBehavior behavior);

        /** Inspect the target class for filter metadata while retaining the invocable proxy. */
        Builder setAopProxyProvider(AopProxyProvider provider);

        Builder addFilters(Filter<?>... filters);

        Builder addFilters(Collection<? extends Filter<?>> filters);

        Builder addDisabledFilters(Filter<?>... filters);

        Builder addDisabledFilters(Collection<? extends Filter<?>> filters);

        Builder addScalarProvider(ScalarProvider<?, ?> provider);

        Builder addPropScalarProviderFactory(PropScalarProviderFactory factory);

        Builder setScalarProvider(ImmutableProp prop, ScalarProvider<?, ?> provider);

        default Builder setScalarProvider(TypedProp<?, ?> prop, ScalarProvider<?, ?> provider) {
            return setScalarProvider(prop.unwrap(), provider);
        }

        Builder addCustomizers(ReactiveCustomizer... customizers);

        Builder addCustomizers(Collection<? extends ReactiveCustomizer> customizers);

        Builder addInitializers(ReactiveInitializer... initializers);

        Builder addInitializers(Collection<? extends ReactiveInitializer> initializers);

        Builder addDraftPreProcessor(DraftPreProcessor<?> draftPreProcessor);

        Builder addDraftPreProcessors(DraftPreProcessor<?>... draftPreProcessors);

        Builder addDraftPreProcessors(Collection<? extends DraftPreProcessor<?>> draftPreProcessors);

        Builder addDraftInterceptor(DraftInterceptor<?, ?> draftInterceptor);

        Builder addDraftInterceptors(DraftInterceptor<?, ?>... draftInterceptors);

        Builder addDraftInterceptors(Collection<? extends DraftInterceptor<?, ?>> draftInterceptors);

        Builder addExceptionTranslator(ReactiveExceptionTranslator<?> exceptionTranslator);

        Builder addExceptionTranslators(Collection<? extends ReactiveExceptionTranslator<?>> exceptionTranslators);

        ReactiveJSqlClient build();
    }
}
