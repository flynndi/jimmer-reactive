package io.github.flynndi.jimmer.reactive.spring;

import java.util.List;
import java.util.Map;
import java.util.Objects;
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
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutable;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTriggers;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCaches;
import io.github.flynndi.jimmer.reactive.impl.ReactiveStatements;
import io.github.flynndi.jimmer.reactive.spring.transaction.SpringConnectionManager;
import io.r2dbc.spi.ConnectionFactory;
import reactor.adapter.JdkFlowAdapter;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Cold Jimmer operations that participate in the subscriber's Spring R2DBC transaction.
 *
 * <p>
 * Each subscription gets its own execution context. Prepared queries retain their AST
 * and the filter predicates applied on first render. If the tenant depends on the subscriber,
 * select the filters and build the query inside {@code Mono.deferContextual}.
 * Re-subscribing to a write executes it again.
 */
public final class ReactorJSqlClient {

    private final Mono<SpringConnectionManager> managers;
    private final ReactiveJSqlClientImplementor client;

    private ReactorJSqlClient(
            Mono<SpringConnectionManager> managers, ReactiveJSqlClient client) {
        this.managers = managers;
        if (!(client instanceof ReactiveJSqlClientImplementor implementor)) {
            throw new IllegalArgumentException("Expected a client built by ReactiveJSqlClient.newBuilder()");
        }
        this.client = implementor;
    }

    /** Reuse a configured Jimmer client. All managed operations must route through the same Spring factory. */
    public static ReactorJSqlClient create(ConnectionFactory factory, ReactiveJSqlClient client) {
        var sql = new ReactorJSqlClient(SpringConnectionManager.forFactory(factory), client);
        if (sql.client.getSlaveConnectionManager() != null) {
            throw new IllegalArgumentException("A slave connection manager would bypass the Spring transaction");
        }
        return sql;
    }

    public <T extends TableProxy<?>> ReactorMutableRootQuery<T> createQuery(T table) {
        return new ReactorMutableRootQuery<>(this, client.createQuery(table));
    }

    public <SE, ST extends Table<SE>, TE, TT extends Table<TE>> ReactorMutableRootQuery<AssociationTable<SE, ST, TE, TT>> createQuery(
            AssociationTable<SE, ST, TE, TT> table) {
        return new ReactorMutableRootQuery<>(this, client.createQuery(table));
    }

    public <T extends BaseTable> ReactorMutableRootQuery<T> createQuery(T baseTable) {
        return new ReactorMutableRootQuery<>(this, client.createQuery(baseTable));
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

    public <S extends TableLike<?>> ReactorMutableInsert<S> createInsert(TableProxy<?> target, S source) {
        return new ReactorMutableInsert<>(this, client.createInsert(target, source));
    }

    public <S extends TableLike<?>> ReactorMutableInsert<S> createInsert(AssociationTable<?, ?, ?, ?> target, S source) {
        return new ReactorMutableInsert<>(this, client.createInsert(target, source));
    }

    public <S extends TableLike<?>> ReactorMutableUpsert<S> createUpsert(TableProxy<?> target, S source) {
        return new ReactorMutableUpsert<>(this, client.createUpsert(target, source));
    }

    public <T extends TableProxy<?>> ReactorMutableUpdate<T> createUpdate(T table) {
        return new ReactorMutableUpdate<>(this, client.createUpdate(table));
    }

    public <T extends TableProxy<?>> ReactorMutableDelete<T> createDelete(T table) {
        return new ReactorMutableDelete<>(this, client.createDelete(table));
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

    public ReactorJSqlClient filters(Consumer<FilterConfig> block) {
        var derived = client.filters(block);
        return derived == client ? this : new ReactorJSqlClient(managers, derived);
    }

    public ReactorEntities getEntities() {
        return new ReactorEntities(this, client.getEntities());
    }

    public ReactorAssociations getAssociations(TypedProp.Association<?, ?> prop) {
        return new ReactorAssociations(this, client.getAssociations(prop));
    }

    public ReactorAssociations getAssociations(ImmutableProp prop) {
        return new ReactorAssociations(this, client.getAssociations(prop));
    }

    public ReactorAssociations getAssociations(AssociationType associationType) {
        return new ReactorAssociations(this, client.getAssociations(associationType));
    }

    /** Build and execute a Jimmer query or command inside the callback on each subscription. */
    public <R> Mono<R> execute(Function<? super ReactiveJSqlClient, ? extends CompletionStage<R>> operation) {
        Objects.requireNonNull(operation, "operation");
        return managers
                .flatMap(manager -> Mono.fromCompletionStage(() -> operation.apply(client.withConnectionManager(manager))));
    }

    <R> Mono<R> submit(Function<ReactiveStatements, CompletionStage<R>> operation) {
        return managers.flatMap(manager -> Mono.fromCompletionStage(() -> operation.apply(new ReactiveStatements(manager))));
    }

    <R> Flux<R> submitMany(Function<ReactiveStatements, Flow.Publisher<R>> operation) {
        return streamWith(manager -> operation.apply(new ReactiveStatements(manager)));
    }

    <R> Flux<R> stream(Function<ReactiveJSqlClient, Flow.Publisher<R>> operation) {
        return streamWith(manager -> operation.apply(client.withConnectionManager(manager)));
    }

    private <R> Flux<R> streamWith(Function<SpringConnectionManager, Flow.Publisher<R>> operation) {
        return managers.flatMapMany(manager -> JdkFlowAdapter.flowPublisherToFlux(operation.apply(manager)));
    }

    <R> ReactorExecutable<R> prepare(ReactiveExecutable<R> command) {
        return () -> submit(scope -> scope.executePrepared(command));
    }

    public <E> Mono<E> findById(Class<E> type, Object id) {
        return getEntities().findById(type, id);
    }

    public <E> Mono<E> findById(Fetcher<E> fetcher, Object id) {
        return getEntities().findById(fetcher, id);
    }

    public <E> Mono<E> findOneById(Class<E> type, Object id) {
        return getEntities().findOneById(type, id);
    }

    public <E> Mono<E> findOneById(Fetcher<E> fetcher, Object id) {
        return getEntities().findOneById(fetcher, id);
    }

    public <E> Mono<List<E>> findByIds(Class<E> type, Iterable<?> ids) {
        return getEntities().findByIds(type, ids);
    }

    public <E> Mono<List<E>> findByIds(Fetcher<E> fetcher, Iterable<?> ids) {
        return getEntities().findByIds(fetcher, ids);
    }

    public <ID, E> Mono<Map<ID, E>> findMapByIds(Class<E> type, Iterable<ID> ids) {
        return getEntities().findMapByIds(type, ids);
    }

    public <ID, E> Mono<Map<ID, E>> findMapByIds(Fetcher<E> fetcher, Iterable<ID> ids) {
        return getEntities().findMapByIds(fetcher, ids);
    }

    public <E> Mono<SimpleSaveResult<E>> save(E entity) {
        return getEntities().save(entity);
    }

    public <E> Mono<SimpleSaveResult<E>> save(E entity, SaveMode mode, AssociatedSaveMode associatedMode) {
        return getEntities().save(entity, mode, associatedMode);
    }

    public <E> ReactorSimpleEntitySaveCommand<E> saveCommand(E entity) {
        return getEntities().saveCommand(entity);
    }

    public <E> ReactorBatchEntitySaveCommand<E> saveEntitiesCommand(Iterable<E> entities) {
        return getEntities().saveEntitiesCommand(entities);
    }

    public <E> Mono<BatchSaveResult<E>> saveEntities(Iterable<E> entities, SaveMode mode, AssociatedSaveMode associatedMode) {
        return getEntities().saveEntities(entities, mode, associatedMode);
    }

    /** Bypasses user filters, including tenant filters. Use createDelete for a filtered root selection. */
    public Mono<DeleteResult> deleteById(Class<?> type, Object id) {
        return getEntities().delete(type, id);
    }

    public Mono<DeleteResult> deleteById(Class<?> type, Object id, DeleteMode mode) {
        return getEntities().delete(type, id, mode);
    }

    /** Bypasses user filters, including tenant filters. Use createDelete for a filtered root selection. */
    public Mono<DeleteResult> deleteByIds(Class<?> type, Iterable<?> ids) {
        return getEntities().deleteAll(type, ids);
    }

    public Mono<DeleteResult> deleteByIds(Class<?> type, Iterable<?> ids, DeleteMode mode) {
        return getEntities().deleteAll(type, ids, mode);
    }

    /** The caller retains ownership of the supplied connection and transaction. */
    public <R> Mono<R> withConnection(ReactiveConnection connection, Function<ReactorJSqlClient, Mono<R>> work) {
        Objects.requireNonNull(connection, "connection");
        Objects.requireNonNull(work, "work");
        return Mono.deferContextual(context -> {
            var cancellation = new CompletableFuture<Void>();
            return Mono.fromCompletionStage(() -> client.withConnection(connection, bound -> {
                var scoped = new ReactorJSqlClient(managers, bound);
                var callback = work.apply(scoped).contextWrite(context).toFuture();
                cancellation.thenRun(() -> callback.cancel(false));
                return callback;
            })).doOnCancel(() -> cancellation.complete(null));
        });
    }
}
