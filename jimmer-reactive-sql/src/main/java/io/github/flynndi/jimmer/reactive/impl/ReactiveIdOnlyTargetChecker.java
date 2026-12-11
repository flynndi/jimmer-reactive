package io.github.flynndi.jimmer.reactive.impl;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.fetcher.impl.Ids;
import org.babyfish.jimmer.sql.runtime.*;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Check ID-only targets on the save connection, once per association path. */
final class ReactiveIdOnlyTargetChecker {

    static CompletionStage<Void> check(ReactiveJSqlClientImplementor client, StatementExecution statements, ImmutableSpi root) {
        var targets = new LinkedHashMap<MutationPath, Set<Object>>();
        collect(client, root, MutationPath.root(root.__type()), targets);
        CompletionStage<Void> result = CompletableFuture.completedFuture(null);
        for (var entry : targets.entrySet()) {
            result = result.thenCompose(ignored -> checkIds(client, statements, entry.getKey(), entry.getValue()));
        }
        return result;
    }

    private static void collect(ReactiveJSqlClientImplementor client, ImmutableSpi entity, MutationPath path,
                                Map<MutationPath, Set<Object>> targets) {
        for (var prop : entity.__type().getProps().values()) {
            if (!prop.isAssociation(TargetLevel.PERSISTENT) || !entity.__isLoaded(prop.getId())) {
                continue;
            }
            Object value = entity.__get(prop.getId());
            if (value == null) {
                continue;
            }
            var targetPath = path.to(prop);
            var values = value instanceof List<?> list ? list : List.of(value);
            for (var item : values) {
                var target = (ImmutableSpi) item;
                if (!ImmutableObjects.isIdOnly(target)) {
                    collect(client, target, targetPath, targets);
                } else if (client.getIdOnlyTargetCheckingLevel() == IdOnlyTargetCheckingLevel.ALL ||
                        !prop.isTargetForeignKeyReal(client.getMetadataStrategy())) {
                    targets.computeIfAbsent(targetPath, ignored -> new LinkedHashSet<>()).add(Ids.idOf(target));
                }
            }
        }
    }

    private static <ID> CompletionStage<Void> checkIds(ReactiveJSqlClientImplementor client, StatementExecution statements,
                                               MutationPath path, Set<ID> ids) {
        var query = new MutableRootQueryImpl<Table<?>>(client, path.getType(), ExecutionPurpose.MUTATE, FilterLevel.IGNORE_ALL);
        Table<?> table = query.getTable();
        var id = table.<ID>getId();
        var plan = QueryPlan.prepare(query.where(id.in(ids)).select(id));
        return statements.select(plan).thenAccept(rows -> {
            var found = QueryRows.read(client, plan, rows);
            if (found.size() < ids.size()) {
                var missing = new LinkedHashSet<>(ids);
                missing.removeAll(found);
                throw new SaveException.IllegalTargetId(path, "Missing target IDs for " + path.getProp() + ": " + missing,
                        path.getProp(), missing);
            }
        });
    }
}
