package io.github.flynndi.jimmer.reactive.impl;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

import org.babyfish.jimmer.meta.EmbeddedLevel;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationFetch;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationQueries;
import org.babyfish.jimmer.sql.fetcher.impl.ColumnAccessors;
import org.babyfish.jimmer.sql.fetcher.impl.FetchTarget;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherImpl;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherSelection;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherUtil;
import org.babyfish.jimmer.sql.fetcher.impl.Ids;
import org.babyfish.jimmer.sql.fetcher.impl.JoinFetchFieldVisitor;
import org.babyfish.jimmer.sql.fetcher.impl.Shapes;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.Reader;
import org.babyfish.jimmer.sql.runtime.Readers;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;

final class QueryRows {

    private final ReactiveJSqlClientImplementor client;
    private final @Nullable AssociationFetch fetch;
    private final @Nullable AssociationQueries queries;
    private final @Nullable QueryRows continuation;
    private final boolean cacheable;

    QueryRows(ReactiveJSqlClientImplementor client, List<Selection<?>> selections) {
        this(client, AssociationFetch.describe(client, selections));
    }

    private QueryRows(ReactiveJSqlClientImplementor client, @Nullable AssociationFetch fetch) {
        this.client = client;
        this.fetch = fetch;
        queries = fetch != null ? AssociationQueries.forField(client, fetch.field()) : null;
        continuation = fetch != null && fetch.continuation() != null ? new QueryRows(client, fetch.continuation()) : null;
        cacheable = false;
    }

    private QueryRows(QueryRows source) {
        client = source.client;
        fetch = source.fetch;
        queries = source.queries;
        continuation = source.continuation != null ? source.continuation.forRead(true) : null;
        cacheable = true;
    }

    // Keep preflight validation before the lease and evaluate field filters only once.
    QueryRows forRead(boolean useCaches) {
        return useCaches ? new QueryRows(this) : this;
    }

    <R> CompletionStage<List<R>> select(StatementExecution statements, QueryPlan<R> plan) {
        return resolve(statements, plan, null).thenApply(rows -> finish(plan, rows));
    }

    CompletionStage<List<?>> byIds(StatementExecution statements, QueryPlan<?> plan, ImmutableType type,
            Collection<?> ids, Function<List<Object>, QueryPlan<?>> replan) {
        if (!cacheable || type.getInheritanceInfo() != null || client.getCaches().getObjectCache(type) == null) {
            return resolve(statements, plan, null);
        }
        var fetcher = plan.selections().getFirst() instanceof FetcherSelection<?> selection ? selection.getFetcher()
                : new FetcherImpl<>(type.getJavaClass()).allTableFields();
        // JOINs and SQL formulas can depend on other rows. Embedded projections require nested shapes.
        if (fetcher.getFieldMap().values().stream().anyMatch(field -> JoinFetchFieldVisitor.isJoinField(field, client) ||
                field.getProp().isFormula() && field.getProp().getSqlTemplate() != null ||
                field.getChildFetcher() != null && field.getProp().isEmbedded(EmbeddedLevel.SCALAR))) {
            return resolve(statements, plan, null);
        }
        var cache = ReactiveCacheLoader.object(client, statements, type);
        if (cache == null)
            return resolve(statements, plan, null);
        return cache.load(ids, missing -> {
            var batch = missing.size() == ids.size() ? plan : replan.apply(missing);
            return statements.select(batch).thenApply(result -> {
                var loaded = new HashMap<Object, Object>();
                for (var row : raw(client, batch, result))
                    loaded.put(Ids.idOf((ImmutableSpi) row), row);
                return loaded;
            });
        }, Shapes.projector(fetcher)).thenCompose(values -> {
            values.values().removeIf(Objects::isNull);
            return resolve(statements, plan, new ArrayList<>(values.values()));
        });
    }

    private CompletionStage<List<?>> resolve(StatementExecution statements, QueryPlan<?> plan, @Nullable List<?> rawRows) {
        return resolve(statements, plan, rawRows, FetchTarget.transientFields(client, plan.selections()));
    }

    private CompletionStage<List<?>> resolve(StatementExecution statements, QueryPlan<?> plan,
            @Nullable List<?> rawRows, List<FetchTarget> targets) {
        return resolveAssociation(statements, plan, selectResolved(statements, plan, rawRows, targets),
                fetch != null ? fetch.selectionIndex() : 0);
    }

    private CompletionStage<List<?>> resolveAssociation(StatementExecution statements, QueryPlan<?> plan,
            CompletionStage<List<?>> rows, int column) {
        if (fetch == null)
            return rows;
        return rows.thenCompose(values -> {
            if (values.isEmpty())
                return CompletableFuture.completedFuture(values);
            var cache = cacheable ? ReactiveCacheLoader.property(client, statements, fetch.field()) : null;
            var loader = new AssociationLoader(fetch, cache, (ids, byTargetId) -> {
                var batch = queries.prepare(ids, byTargetId);
                var field = fetch.field();
                var type = field.getProp().getTargetType();
                if (cacheable && byTargetId && field.getFilter() == null &&
                        client.getCaches().getObjectCache(type) != null) {
                    var targets = continuation != null ? continuation
                            : new QueryRows(client, (AssociationFetch) null).forRead(true);
                    return targets.byIds(statements, batch, type, ids, missing -> queries.prepare(missing, true));
                }
                // A grouped association batch projects (owner id, target).
                var loaded = selectResolved(statements, batch, null, FetchTarget.transientFields(client, batch.selections()));
                return continuation != null
                        ? continuation.resolveAssociation(statements, batch, loaded, batch.selections().size() - 1)
                        : loaded;
            });
            return load(plan, values, column, loader::load);
        });
    }

    private CompletionStage<List<?>> selectResolved(StatementExecution statements, QueryPlan<?> plan,
            @Nullable List<?> rawRows, List<FetchTarget> targets) {
        CompletionStage<List<?>> rows = rawRows != null ? CompletableFuture.completedFuture(rawRows)
                : statements.select(plan).thenApply(result -> raw(client, plan, result));
        for (var target : targets) {
            rows = rows.thenCompose(values -> load(plan, values, target.selectionIndex(),
                    entities -> resolve(statements, target, entities)));
        }
        return rows;
    }

    private CompletionStage<List<?>> resolve(StatementExecution statements, FetchTarget target, List<?> entities) {
        var index = new AssociationIndex(target, entities);
        var keys = index.keys();
        if (keys.isEmpty())
            return CompletableFuture.completedFuture(entities);
        var values = new HashMap<Object, Object>();
        CompletionStage<Void> done = CompletableFuture.completedFuture(null);
        for (int start = 0; start < keys.size();) {
            int end = start + Math.min(target.batchSize(), keys.size() - start);
            var batch = keys.subList(start, end);
            done = done.thenCompose(ignored -> {
                statements.checkCancelled();
                return client
                        .resolveTransient(target.field(), batch, statements.connection(), statements.cancelled(), cacheable)
                        .thenAccept(values::putAll);
            });
            start = end;
        }
        return done.thenApply(ignored -> {
            statements.checkCancelled();
            return index.attach(values::get);
        });
    }

    <R> Function<StatementExecution, CompletionStage<Void>> stream(QueryPlan<R> plan, QuerySubscription<R> subscription) {
        var targets = FetchTarget.transientFields(client, plan.selections());
        var field = fetch != null ? fetch.field() : targets.isEmpty() ? null : targets.getFirst().field();
        var reader = Readers.createReader(client, plan);
        // Decode each row while the driver owns it. Only resolved objects cross an async boundary.
        Function<ReactiveResultSet.Row, List<?>> decode = row -> raw(client, reader, new ReactiveResultSet(List.of(row)));
        return statements -> {
            if (field != null) {
                var executor = statements.connection().streamBatchExecutor();
                if (executor == null)
                    throw new UnsupportedOperationException("Cannot query " + field.getProp() +
                            " while streaming on this connection. Use execute() or a single SQL projection");
                var lookups = statements.forStreamBatch(subscription::stopped);
                var translation = statements.translation();
                subscription.resolveBatches(executor, batch -> translation == null
                        ? resolve(lookups, plan, batch, targets)
                        : translation.duringStream(() -> resolve(lookups, plan, batch, targets)));
                return statements.connection().withStreamBatches(subscription,
                        () -> subscription.read(statements, plan, decode));
            }
            return subscription.read(statements, plan, decode);
        };
    }

    static <R> List<R> read(ReactiveJSqlClientImplementor client, QueryPlan<R> plan, ReactiveResultSet result) {
        return finish(plan, raw(client, plan, result));
    }

    private static CompletionStage<List<?>> load(QueryPlan<?> plan, List<?> rows, int column,
            Function<List<?>, CompletionStage<List<?>>> loader) {
        if (plan.tupleCreator() == null && plan.selections().size() == 1) {
            return loader.apply(rows);
        }
        var creator = plan.tupleCreator();
        var entities = rows.stream().map(row -> ColumnAccessors.get(row, column, creator)).toList();
        return loader.apply(entities).thenApply(loaded -> {
            var result = new ArrayList<>(rows.size());
            var replacement = new HashMap<Integer, Object>(1);
            for (int i = 0; i < rows.size(); i++) {
                replacement.put(column, loaded.get(i));
                result.add(ColumnAccessors.setRaw(rows.get(i), replacement, creator));
            }
            return result;
        });
    }

    @SuppressWarnings("unchecked")
    static <R> List<R> finish(QueryPlan<R> plan, List<?> rows) {
        for (var selection : plan.selections()) {
            if (selection instanceof FetcherSelection<?> fetch && fetch.getConverter() != null) {
                return rows.stream().map(row -> (R) FetcherUtil.convert(
                        plan.selections(), plan.tupleCreator(), row)).toList();
            }
        }
        // FetcherUtil.convert above invokes the tuple creator when it replaces a DTO column.
        if (plan.tupleCreator() != null) {
            return rows.stream().map(row -> (R) plan.tupleCreator().createTuple((Object[]) row)).toList();
        }
        return (List<R>) rows;
    }

    static List<?> raw(ReactiveJSqlClientImplementor client, QueryPlan<?> plan, ReactiveResultSet result) {
        return raw(client, Readers.createReader(client, plan), result);
    }

    private static List<?> raw(ReactiveJSqlClientImplementor client, Reader<?> reader, ReactiveResultSet result) {
        try {
            return Readers.readRows(client, reader, MemoryResultSet.open(result, client.getZoneId()));
        } catch (SQLException ex) {
            throw new ExecutionException("Could not read reactive query results", ex);
        }
    }
}
