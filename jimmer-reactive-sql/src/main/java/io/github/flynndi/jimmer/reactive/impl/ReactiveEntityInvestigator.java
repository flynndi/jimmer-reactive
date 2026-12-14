package io.github.flynndi.jimmer.reactive.impl;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.query.TypedRootQuery;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.meta.SingleColumn;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.MutationPath;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;

/** Investigates loaded model keys on the write connection only while the transaction can run another statement. */
final class ReactiveEntityInvestigator {

    static CompletionStage<Throwable> investigate(StatementExecution statements, ReactiveJSqlClientImplementor client,
            ImmutableSpi entity, SaveMode mode, UniqueConstraintViolation conflict) {
        var type = entity.__type();
        var strategy = client.getMetadataStrategy();
        String table = conflict.getTable();
        if (table == null) {
            return CompletableFuture.completedFuture(conflict);
        }
        String qualifiedTable = conflict.getSchema() != null ? conflict.getSchema() + "." + table : table;
        if (!client.getEntityManager().getTypeMapByServiceAndTable(
                type.getMicroServiceName(), qualifiedTable, strategy).containsValue(type)) {
            return CompletableFuture.completedFuture(conflict);
        }

        var id = type.getIdProp();
        var keys = type.getKeyMatcher();
        ImmutableProp owner = null;
        if (mode != SaveMode.INSERT_ONLY) {
            if (entity.__isLoaded(id.getId())) {
                owner = id;
            } else {
                var matched = keys.matchedKeyProps(entity);
                if (matched.size() != 1) {
                    return CompletableFuture.completedFuture(conflict);
                }
                owner = matched.iterator().next();
            }
        }
        var candidates = new LinkedHashSet<ImmutableProp>();
        if (mode == SaveMode.INSERT_ONLY && entity.__isLoaded(id.getId())) {
            candidates.add(id);
        }
        for (var group : keys.toMap().values()) {
            if (group.size() == 1) {
                var key = group.iterator().next();
                if (key != owner && key.isScalar(TargetLevel.ENTITY) && key.getStorage(strategy) instanceof SingleColumn &&
                        entity.__isLoaded(key.getId()) && entity.__get(key.getId()) != null) {
                    candidates.add(key);
                }
            }
        }
        if (candidates.isEmpty()) {
            return CompletableFuture.completedFuture(conflict);
        }

        // Each matching branch returns its property index. The database compares the typed values.
        var props = new ArrayList<>(candidates);
        TypedRootQuery<Integer> query = match(client, entity, props.getFirst(), owner, 0);
        for (int i = 1; i < props.size(); i++) {
            query = TypedRootQuery.unionAll(query, match(client, entity, props.get(i), owner, i));
        }
        var plan = QueryPlan.prepare(query);
        return statements.select(plan).thenApply(rows -> {
            var matches = QueryRows.read(client, plan, rows);
            if (matches.size() != 1) {
                return conflict;
            }
            var prop = props.get(matches.getFirst());
            return new SaveException.NotUnique(MutationPath.root(type),
                    "An existing row has the same value for " + prop,
                    Set.of(prop), entity.__get(prop.getId()), conflict);
        });
    }

    private static TypedRootQuery<Integer> match(ReactiveJSqlClientImplementor client, ImmutableSpi entity,
            ImmutableProp candidate, @Nullable ImmutableProp owner, int index) {
        var query = new MutableRootQueryImpl<Table<?>>(client, entity.__type(),
                ExecutionPurpose.command(QueryReason.INVESTIGATE_CONSTRAINT_VIOLATION_ERROR), FilterLevel.IGNORE_USER_FILTERS);
        Table<?> table = query.getTable();
        query.where(table.get(candidate).eq(entity.__get(candidate.getId())));
        if (owner != null) {
            var identifier = table.get(owner);
            var other = identifier.ne(entity.__get(owner.getId()));
            query.where(owner.isNullable() ? Predicate.or(other, identifier.isNull()) : other);
        }
        return query.select(Expression.constant(index)).limit(1);
    }
}
