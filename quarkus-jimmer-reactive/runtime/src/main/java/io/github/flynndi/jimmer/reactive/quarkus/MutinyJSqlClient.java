package io.github.flynndi.jimmer.reactive.quarkus;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.function.Consumer;
import java.util.function.Function;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TypedProp;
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
import org.babyfish.jimmer.sql.event.TriggerType;
import org.babyfish.jimmer.sql.event.binlog.BinLog;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.filter.FilterConfig;
import org.babyfish.jimmer.sql.filter.Filters;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTriggers;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCaches;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;

/** Each subscription starts a new operation on the underlying data source's client. */
public final class MutinyJSqlClient {

    private final ReactiveJSqlClient client;

    public MutinyJSqlClient(ReactiveJSqlClient client) {
        this.client = Objects.requireNonNull(client, "client");
    }

    public <T extends TableProxy<?>> MutinyMutableRootQuery<T> createQuery(T table) {
        return new MutinyMutableRootQuery<>(client.createQuery(table));
    }

    public <SE, ST extends Table<SE>, TE, TT extends Table<TE>> MutinyMutableRootQuery<AssociationTable<SE, ST, TE, TT>> createQuery(
            AssociationTable<SE, ST, TE, TT> table) {
        return new MutinyMutableRootQuery<>(client.createQuery(table));
    }

    public <T extends BaseTable> MutinyMutableRootQuery<T> createQuery(T baseTable) {
        return new MutinyMutableRootQuery<>(client.createQuery(baseTable));
    }

    public MutableBaseQuery createBaseQuery() {
        return client.createBaseQuery();
    }

    public MutableBaseQuery createBaseQuery(TableProxy<?> table) {
        return client.createBaseQuery(table);
    }

    public MutableBaseQuery createBaseQuery(AssociationTable<?, ?, ?, ?> table) {
        return client.createBaseQuery(table);
    }

    public MutableBaseQuery createBaseQuery(BaseTable table) {
        return client.createBaseQuery(table);
    }

    public <T extends TableProxy<?>, R extends TableLike<?>> MutableRecursiveBaseQuery<R> createBaseQuery(
            T table,
            RecursiveRef<R> recursiveRef,
            WeakJoin<T, R> weakJoinLambda) {
        return client.createBaseQuery(table, recursiveRef, weakJoinLambda);
    }

    public <T extends TableProxy<?>, R extends TableLike<?>> MutableRecursiveBaseQuery<R> createBaseQuery(
            T table,
            RecursiveRef<R> recursiveRef,
            Class<? extends WeakJoin<T, R>> weakJoinType) {
        return client.createBaseQuery(table, recursiveRef, weakJoinType);
    }

    public <S extends TableLike<?>> MutinyMutableInsert<S> createInsert(TableProxy<?> target, S source) {
        return new MutinyMutableInsert<>(client.createInsert(target, source));
    }

    public <S extends TableLike<?>> MutinyMutableInsert<S> createInsert(AssociationTable<?, ?, ?, ?> target, S source) {
        return new MutinyMutableInsert<>(client.createInsert(target, source));
    }

    public <S extends TableLike<?>> MutinyMutableUpsert<S> createUpsert(TableProxy<?> target, S source) {
        return new MutinyMutableUpsert<>(client.createUpsert(target, source));
    }

    public <T extends TableProxy<?>> MutinyMutableUpdate<T> createUpdate(T table) {
        return new MutinyMutableUpdate<>(client.createUpdate(table));
    }

    public <T extends TableProxy<?>> MutinyMutableDelete<T> createDelete(T table) {
        return new MutinyMutableDelete<>(client.createDelete(table));
    }

    public MutableSubQuery createSubQuery(TableProxy<?> table) {
        return client.createSubQuery(table);
    }

    public ReactiveCaches getCaches() {
        return client.getCaches();
    }

    public TriggerType getTriggerType() {
        return client.getTriggerType();
    }

    public BinLog getBinLog() {
        return client.getBinLog();
    }

    public ReactiveTriggers getTriggers(boolean transaction) {
        return client.getTriggers(transaction);
    }

    public ReactiveTriggers getTriggers() {
        return client.getTriggers();
    }

    public Filters getFilters() {
        return client.getFilters();
    }

    public MutinyJSqlClient filters(Consumer<FilterConfig> block) {
        var derived = client.filters(block);
        return derived == client ? this : new MutinyJSqlClient(derived);
    }

    public MutinyEntities getEntities() {
        return new MutinyEntities(client.getEntities());
    }

    public MutinyAssociations getAssociations(TypedProp.Association<?, ?> prop) {
        return new MutinyAssociations(client.getAssociations(prop));
    }

    public MutinyAssociations getAssociations(ImmutableProp prop) {
        return new MutinyAssociations(client.getAssociations(prop));
    }

    public MutinyAssociations getAssociations(AssociationType associationType) {
        return new MutinyAssociations(client.getAssociations(associationType));
    }

    /** Build and execute a Jimmer query or command inside the callback on each subscription. */
    public <R> Uni<R> execute(Function<? super ReactiveJSqlClient, ? extends CompletionStage<R>> operation) {
        Objects.requireNonNull(operation, "operation");
        return Uni.createFrom().completionStage(() -> operation.apply(client));
    }

    <R> Multi<R> stream(Function<ReactiveJSqlClient, Flow.Publisher<R>> operation) {
        return Multi.createFrom().deferred(() -> MutinyTypedRootQuery.rows(operation.apply(client)));
    }

    public <E> Uni<@Nullable E> findById(Class<E> type, Object id) {
        return execute(sql -> sql.findById(type, id));
    }

    public <E> Uni<@Nullable E> findById(Fetcher<E> fetcher, Object id) {
        return execute(sql -> sql.findById(fetcher, id));
    }

    public <E> Uni<E> findOneById(Class<E> type, Object id) {
        return execute(sql -> sql.findOneById(type, id));
    }

    public <E> Uni<E> findOneById(Fetcher<E> fetcher, Object id) {
        return execute(sql -> sql.findOneById(fetcher, id));
    }

    public <E> Uni<List<E>> findByIds(Class<E> type, Iterable<?> ids) {
        return execute(sql -> sql.findByIds(type, ids));
    }

    public <E> Uni<List<E>> findByIds(Fetcher<E> fetcher, Iterable<?> ids) {
        return execute(sql -> sql.findByIds(fetcher, ids));
    }

    public <ID, E> Uni<Map<ID, E>> findMapByIds(Class<E> type, Iterable<ID> ids) {
        return execute(sql -> sql.findMapByIds(type, ids));
    }

    public <ID, E> Uni<Map<ID, E>> findMapByIds(Fetcher<E> fetcher, Iterable<ID> ids) {
        return execute(sql -> sql.findMapByIds(fetcher, ids));
    }

    public <E> Uni<SimpleSaveResult<E>> save(E entity) {
        return execute(sql -> sql.save(entity));
    }

    public <E> Uni<SimpleSaveResult<E>> save(E entity, SaveMode mode, AssociatedSaveMode associatedMode) {
        return execute(sql -> sql.save(entity, mode, associatedMode));
    }

    public <E> MutinySimpleEntitySaveCommand<E> saveCommand(E entity) {
        return new MutinySimpleEntitySaveCommand<>(client.saveCommand(entity));
    }

    public <E> MutinyBatchEntitySaveCommand<E> saveEntitiesCommand(Iterable<E> entities) {
        return new MutinyBatchEntitySaveCommand<>(client.saveEntitiesCommand(entities));
    }

    public <E> Uni<BatchSaveResult<E>> saveEntities(Iterable<E> entities, SaveMode mode, AssociatedSaveMode associatedMode) {
        return execute(sql -> sql.saveEntities(entities, mode, associatedMode));
    }

    /** Bypasses user filters, including tenant filters. Use createDelete for a filtered root selection. */
    public Uni<DeleteResult> deleteById(Class<?> type, Object id) {
        return execute(sql -> sql.deleteById(type, id));
    }

    public Uni<DeleteResult> deleteById(Class<?> type, Object id, DeleteMode mode) {
        return execute(sql -> sql.deleteById(type, id, mode));
    }

    /** Bypasses user filters, including tenant filters. Use createDelete for a filtered root selection. */
    public Uni<DeleteResult> deleteByIds(Class<?> type, Iterable<?> ids) {
        return execute(sql -> sql.deleteByIds(type, ids));
    }

    public Uni<DeleteResult> deleteByIds(Class<?> type, Iterable<?> ids, DeleteMode mode) {
        return execute(sql -> sql.deleteByIds(type, ids, mode));
    }

    /** The caller owns the connection and its transaction. Each subscription opens a new callback scope. */
    public <R> Uni<R> withConnection(ReactiveConnection connection, Function<MutinyJSqlClient, Uni<R>> work) {
        Objects.requireNonNull(connection, "connection");
        Objects.requireNonNull(work, "work");
        return Uni.createFrom().context(context -> {
            var cancellation = new CompletableFuture<Void>();
            return Uni.createFrom().completionStage(() -> client.withConnection(connection, bound -> {
                if (cancellation.isDone()) {
                    return CompletableFuture.<R> failedFuture(new CancellationException());
                }
                var result = work.apply(new MutinyJSqlClient(bound)).subscribeAsCompletionStage(context);
                // The core isolates in-flight driver work. Also cancel the user's Uni if it is waiting elsewhere.
                cancellation.thenRun(() -> result.cancel(false));
                return result;
            })).onCancellation().invoke(() -> cancellation.complete(null));
        });
    }
}
