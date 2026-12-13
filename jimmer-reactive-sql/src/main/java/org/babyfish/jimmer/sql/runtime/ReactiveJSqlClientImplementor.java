package org.babyfish.jimmer.sql.runtime;

import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.DraftPreProcessor;
import org.babyfish.jimmer.sql.ast.query.MutableRootQuery;
import org.babyfish.jimmer.sql.ast.query.MutableSubQuery;
import org.babyfish.jimmer.sql.ast.table.AssociationTable;
import org.babyfish.jimmer.sql.ast.table.TableEx;
import org.babyfish.jimmer.sql.fetcher.DtoMetadata;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.filter.FilterConfig;
import org.babyfish.jimmer.sql.meta.GeneratorContext;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveMutableDelete;
import io.github.flynndi.jimmer.reactive.ReactiveMutableRootQuery;
import io.github.flynndi.jimmer.reactive.ReactiveMutableUpdate;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;

/**
 * Internal client contract for Jimmer's query AST, SQL rendering and row readers.
 * Connection ownership and statement submission belong to the reactive execution layer.
 */
public non-sealed interface ReactiveJSqlClientImplementor extends ReactiveJSqlClient, JSqlClientImplementor {
    /** Derive a per-operation client without opening a connection or entering an explicit binding. */
    ReactiveJSqlClientImplementor withConnectionManager(ReactiveConnectionManager manager);

    /** Build a projection against an entity's metadata, using this client's current connection scope. */
    <R> R createQuery(
            ImmutableType type, BiFunction<MutableRootQuery<?>, ReactiveMutableRootQuery<?>, R> block);

    CompletionStage<Integer> executeUpdate(
            ImmutableType type, BiConsumer<MutableRootQuery<?>, ReactiveMutableUpdate<?>> block);

    CompletionStage<Integer> executeDelete(
            ImmutableType type, BiConsumer<MutableRootQuery<?>, ReactiveMutableDelete<?>> block);

    CompletionStage<Map<Object, Object>> resolveTransient(
            Field field, List<Object> ids, ReactiveConnection connection, BooleanSupplier cancelled, boolean cacheable);

    <SE, ST extends TableEx<SE>, TE, TT extends TableEx<TE>> MutableSubQuery createAssociationSubQuery(
            AssociationTable<SE, ST, TE, TT> table);

    boolean isReverseSortOptimizationEnabled();

    int getOffsetOptimizingThreshold();

    EntityManager getEntityManager();

    @Nullable
    ReactiveTransactionCacheOperator getTransactionCacheOperator();

    GeneratorContext getGeneratorContext();

    SqlFormatter getSqlFormatter();

    boolean isSqlLoggingEnabled();

    List<String> getExecutorContextPrefixes();

    ZoneId getZoneId();

    @Override
    ReactiveJSqlClientImplementor filters(Consumer<FilterConfig> block);

    ReferenceFetchType getDefaultReferenceFetchType();

    int getMaxJoinFetchDepth();

    int getDefaultBatchSize();

    int getDefaultListBatchSize();

    boolean isInListPaddingEnabled();

    boolean isExpandedInListPaddingEnabled();

    boolean isMutationTransactionRequired();

    boolean isDefaultTypeChangeAllowed();

    @Nullable
    ReactiveConnectionManager getSlaveConnectionManager();

    boolean isDefaultDissociationActionCheckable();

    boolean isDissociationLogicalDeleteEnabled();

    int getMaxCommandJoinCount();

    IdOnlyTargetCheckingLevel getIdOnlyTargetCheckingLevel();

    boolean isTargetTransferable();

    boolean isDefaultSaveReturningEnabled();

    boolean isDefaultSaveResultReadsAllProperties();

    boolean isConstraintViolationTranslatable();

    boolean hasDraftPreProcessors();

    @Nullable
    DraftPreProcessor<?> getDraftPreProcessor(ImmutableType type);

    @Nullable
    DraftInterceptor<?, ?> getDraftInterceptor(ImmutableType type);

    @Nullable
    ReactiveExceptionTranslator<Exception> getExceptionTranslator();

    boolean hasTransactionListeners(ImmutableType type);

    boolean hasTransactionListeners(ImmutableProp prop);

    String getMicroServiceName();

    <T, S> ScalarProvider<T, S> getScalarProvider(Class<T> type);

    Reader<?> getReader(Class<?> type);

    Reader<?> getReader(ImmutableType type);

    Reader<?> getReader(ImmutableProp prop);

    Reader<?> getViewReader(DtoMetadata<?, ?> metadata);
}
