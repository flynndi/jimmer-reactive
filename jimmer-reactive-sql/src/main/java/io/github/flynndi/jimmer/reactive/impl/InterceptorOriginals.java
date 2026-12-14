// Jimmer Reactive: Adapt PreHandler's original projection to a batched query on the write connection.
package io.github.flynndi.jimmer.reactive.impl;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.fetcher.IdOnlyFetchType;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherImpl;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherImplementor;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.MutationPath;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

final class InterceptorOriginals {
    private InterceptorOriginals() {
    }

    static CompletionStage<List<ImmutableSpi>> load(
            ReactiveJSqlClientImplementor client, StatementExecution statements, List<?> inputs,
            @Nullable DraftInterceptor<?, ?> interceptor, SaveMode mode, boolean trigger) {
        boolean lock = ScalarSaveSql.requiresLockedLookup(client, mode);
        statements.checkTransaction(lock);
        var type = ((ImmutableSpi) inputs.getFirst()).__type();
        var originals = new ArrayList<ImmutableSpi>(Collections.nCopies(inputs.size(), null));
        var groups = new LinkedHashMap<ImmutableProp, Map<Object, List<Integer>>>();
        for (int i = 0; i < inputs.size(); i++) {
            var input = (ImmutableSpi) inputs.get(i);
            var prop = type.getIdProp();
            if (!input.__isLoaded(prop.getId())) {
                prop = ScalarSaveSql.naturalKeyProp(client, input);
                if (lock && prop != null)
                    ScalarSaveSql.requireUniqueKey(input);
                if (prop != null && type.getInheritanceInfo() != null) {
                    throw new UnsupportedOperationException("Single-table inheritance updates require an ID for " + type);
                }
                if (prop == null) {
                    if (mode == SaveMode.NON_IDEMPOTENT_UPSERT)
                        continue;
                    throw new SaveException.NeitherIdNorKey(MutationPath.root(type),
                            "Saving " + type + " requires an ID or a key");
                }
            }
            groups.computeIfAbsent(prop, unused -> new LinkedHashMap<>())
                    .computeIfAbsent(input.__get(prop.getId()), unused -> new ArrayList<>()).add(i);
        }
        // Both PreHandler consumers share the same locked row, even for a natural-key match.
        var fetcher = trigger ? null : projection(type, Objects.requireNonNull(interceptor));
        var root = type.getInheritanceInfo() != null ? type.getInheritanceInfo().getRootType() : type;
        CompletionStage<Void> stage = CompletableFuture.completedFuture(null);
        for (var group : groups.entrySet()) {
            var prop = group.getKey();
            var indexes = group.getValue();
            stage = stage.thenCompose(unused -> {
                var query = new MutableRootQueryImpl<Table<ImmutableSpi>>(client, root,
                        ExecutionPurpose.command(trigger ? QueryReason.TRIGGER : QueryReason.INTERCEPTOR),
                        FilterLevel.IGNORE_USER_FILTERS);
                Table<ImmutableSpi> table = query.getTable();
                var column = table.get(prop.getName());
                query.where(indexes.containsKey(null) ? column.nullableIn(indexes.keySet()) : column.in(indexes.keySet()));
                var plan = QueryPlan.prepare(
                        trigger ? query.select(table).forUpdate() : query.select(table.fetch(fetcher)).forUpdate(lock));
                return statements.select(plan).thenAccept(rows -> {
                    for (ImmutableSpi row : QueryRows.read(client, plan, rows)) {
                        var positions = indexes.get(row.__get(prop.getId()));
                        if (positions == null || originals.get(positions.getFirst()) != null) {
                            throw new ExecutionException("Expected one original row per " + prop);
                        }
                        for (int index : positions)
                            originals.set(index, row);
                    }
                });
            });
        }
        return stage.thenApply(unused -> originals);
    }

    @SuppressWarnings("unchecked")
    private static FetcherImplementor<ImmutableSpi> projection(ImmutableType type, DraftInterceptor<?, ?> interceptor) {
        FetcherImplementor<ImmutableSpi> fetcher = new FetcherImpl<>((Class<ImmutableSpi>) type.getJavaClass());
        for (var key : type.getKeyMatcher().getAllProps()) {
            fetcher = fetcher.add(key.getName(), IdOnlyFetchType.RAW);
        }
        for (var dependency : interceptor.dependencies()) {
            fetcher = fetcher.add(dependency.unwrap().getName(), IdOnlyFetchType.RAW);
        }
        var info = type.getInheritanceInfo();
        if (info != null && type != info.getRootType()) {
            // A sibling with this ID must be distinguished from a missing row. Only load
            // interceptor dependencies on the requested branch.
            return new FetcherImpl<>((Class<ImmutableSpi>) info.getRootType().getJavaClass()).__forType(fetcher);
        }
        return fetcher;
    }
}
