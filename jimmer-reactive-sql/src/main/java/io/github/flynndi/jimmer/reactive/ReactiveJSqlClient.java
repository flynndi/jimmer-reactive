package io.github.flynndi.jimmer.reactive;

import io.github.flynndi.jimmer.reactive.impl.ReactiveJSqlClientBuilder;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TypedProp;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.BatchSaveResult;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.ast.query.MutableSubQuery;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/** Java entry point for asynchronous queries and entity operations. */
public interface ReactiveJSqlClient {

    static Builder newBuilder() {
        return new ReactiveJSqlClientBuilder();
    }

    <T extends TableProxy<?>> ReactiveMutableRootQuery<T> createQuery(T table);

    <T extends TableProxy<?>> ReactiveMutableUpdate<T> createUpdate(T table);

    <T extends TableProxy<?>> ReactiveMutableDelete<T> createDelete(T table);

    ReactiveTriggers getTriggers();

    MutableSubQuery createSubQuery(TableProxy<?> table);

    ReactiveEntities getEntities();

    default <E> CompletionStage<@Nullable E> findById(Class<E> type, Object id) {
        return getEntities().findById(type, id);
    }

    default <E> CompletionStage<@Nullable E> findById(Fetcher<E> fetcher, Object id) {
        return getEntities().findById(fetcher, id);
    }

    default <E> CompletionStage<List<E>> findByIds(Class<E> type, Iterable<?> ids) {
        return getEntities().findByIds(type, ids);
    }

    default <E> CompletionStage<List<E>> findByIds(Fetcher<E> fetcher, Iterable<?> ids) {
        return getEntities().findByIds(fetcher, ids);
    }

    default <E> ReactiveBatchEntitySaveCommand<E> saveEntitiesCommand(Iterable<E> entities) {
        return getEntities().saveEntitiesCommand(entities);
    }

    default <E> CompletionStage<BatchSaveResult<E>> saveEntities(Iterable<E> entities, SaveMode mode, AssociatedSaveMode associatedMode) {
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

    /** The callback's client uses the supplied connection until its stage settles.
     * The caller retains ownership of both the transaction and the connection.
     */
    <R> CompletionStage<R> withConnection(
            ReactiveConnection connection, Function<ReactiveJSqlClient, CompletionStage<R>> work
    );

    interface Builder {
        int DEFAULT_BATCH_SIZE = 128;
        int DEFAULT_LIST_BATCH_SIZE = 16;

        Builder setConnectionManager(ReactiveConnectionManager manager);
        Builder setExecutor(ReactiveExecutor executor);
        Builder setDialect(Dialect dialect);
        Builder setEntityManager(EntityManager entityManager);

        /** Maximum number of nested to-one associations fetched by JOIN in one query. Defaults to 3. */
        Builder setMaxJoinFetchDepth(int maxJoinFetchDepth);

        /** Default number of keys per to-one fetch batch. A field's explicit batch size takes precedence. */
        Builder setDefaultBatchSize(int size);

        /** Default number of parent keys per collection fetch batch. A field's explicit batch size takes precedence. */
        Builder setDefaultListBatchSize(int size);

        /** Repeat the last operand to pad SQL IN lists. Defaults to false. */
        Builder setInListPaddingEnabled(boolean enabled);

        /** Pad tuple IN predicates expanded into individual comparisons. Defaults to false. */
        Builder setExpandedInListPaddingEnabled(boolean enabled);

        /** Require an active transaction before writing. Defaults to false. */
        Builder setMutationTransactionRequired(boolean required);

        /** Translate constraint violations by default. Individual save commands can override this setting. */
        Builder setConstraintViolationTranslatable(boolean translatable);

        Builder addFilters(Filter<?>... filters);
        Builder addScalarProvider(ScalarProvider<?, ?> provider);
        Builder setScalarProvider(ImmutableProp prop, ScalarProvider<?, ?> provider);
        default Builder setScalarProvider(TypedProp<?, ?> prop, ScalarProvider<?, ?> provider) {
            return setScalarProvider(prop.unwrap(), provider);
        }
        ReactiveJSqlClient build();
    }
}
