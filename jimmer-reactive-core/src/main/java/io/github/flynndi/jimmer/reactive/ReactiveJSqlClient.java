package io.github.flynndi.jimmer.reactive;

import io.github.flynndi.jimmer.reactive.impl.ReactiveJSqlClientBuilder;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.ast.query.MutableSubQuery;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/** Entry point for queries whose terminal operations return completion stages. */
public interface ReactiveJSqlClient {

    static Builder newBuilder() {
        return new ReactiveJSqlClientBuilder();
    }

    <T extends TableProxy<?>> ReactiveMutableRootQuery<T> createQuery(T table);

    MutableSubQuery createSubQuery(TableProxy<?> table);

    /** Finds an entity or generated View by ID. Missing or filtered rows return null. */
    <E> CompletionStage<@Nullable E> findById(Class<E> type, Object id);

    <E> CompletionStage<@Nullable E> findById(Fetcher<E> fetcher, Object id);

    /** Ignores null and duplicate IDs. Results follow query order and omit missing entities. */
    <E> CompletionStage<List<E>> findByIds(Class<E> type, Iterable<?> ids);

    <E> CompletionStage<List<E>> findByIds(Fetcher<E> fetcher, Iterable<?> ids);

    <E> ReactiveEntitySaveCommand<E> saveCommand(E entity);

    /** Inserts on one connection. For atomic cascades supply an active transaction. */
    default <E> CompletionStage<SimpleSaveResult<E>> save(E entity, SaveMode mode, AssociatedSaveMode associatedMode) {
        return saveCommand(entity).setMode(mode).setAssociatedModeAll(associatedMode).execute();
    }

    /** The callback's client uses the supplied connection until its stage settles.
     * The caller retains ownership of both the transaction and the connection.
     */
    <R> CompletionStage<R> withConnection(
            ReactiveConnection connection, Function<ReactiveJSqlClient, CompletionStage<R>> work
    );

    interface Builder {
        Builder setConnectionManager(ReactiveConnectionManager manager);
        Builder setExecutor(ReactiveExecutor executor);
        Builder setDialect(Dialect dialect);
        Builder setEntityManager(EntityManager entityManager);

        /** Require an active transaction before writing. Defaults to false. */
        Builder setMutationTransactionRequired(boolean required);

        Builder addFilters(Filter<?>... filters);
        ReactiveJSqlClient build();
    }
}
