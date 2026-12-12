// Jimmer Reactive: Adapt Deleter and MutableDeleteImpl to preflight references and execute on one connection.
package io.github.flynndi.jimmer.reactive.impl;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.association.meta.AssociationType;
import org.babyfish.jimmer.sql.ast.impl.mutation.MutationQuerySupport;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.mutation.AffectedTable;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.ast.mutation.DeleteResult;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.ast.tuple.Tuple3;
import org.babyfish.jimmer.sql.exception.CircularDeletionException;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.filter.impl.LogicalDeletedFilterProvider;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.LogicalDeletedBehavior;
import org.babyfish.jimmer.sql.runtime.MutationPath;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** One execution only. Resolve every CHECK and dependency before issuing the first mutation. */
final class ReactiveDeleter {

    private record Mutation(AffectedTable table, Tuple3<String, List<Object>, List<Integer>> sql) {}

    private final ReactiveJSqlClientImplementor client;
    private final StatementExecution statements;
    private final DeleteMode mode;
    private final Map<ImmutableProp, DissociateAction> actions;
    private final Set<Tuple2<ImmutableType, Set<Object>>> active = new HashSet<>();
    private final List<Mutation> mutations = new ArrayList<>();

    ReactiveDeleter(
            ReactiveJSqlClientImplementor client, StatementExecution statements,
            DeleteMode mode, Map<ImmutableProp, DissociateAction> actions
    ) {
        this.client = client;
        this.statements = statements;
        this.mode = mode;
        this.actions = actions;
    }

    CompletionStage<DeleteResult> execute(ImmutableType type, Collection<Object> ids) {
        return execute(byIds(type, ids, logical(type)), false);
    }

    CompletionStage<DeleteResult> execute(MutableRootQueryImpl<? extends Table<?>> query) {
        return execute(query, true);
    }

    private CompletionStage<DeleteResult> execute(MutableRootQueryImpl<? extends Table<?>> query, boolean conditional) {
        var type = query.getType();
        boolean logical = logical(type);
        validate(type);
        if (conditional && logical && client.getFilters().getBehavior(type) != LogicalDeletedBehavior.DEFAULT) {
            query.where(LogicalDeletedFilterProvider.notDeleted(query.getTable(), type.getLogicalDeletedInfo()));
        }
        var entities = client.getEntityManager();
        var info = entities.getDissociationInfo(type);
        // getDissociationInfo alone misses incoming associations without an inverse property.
        if ((info == null || info.getProps().isEmpty()) && entities.getAllBackProps(type).stream()
                .noneMatch(p -> p.isMiddleTableDefinition() || p.isColumnDefinition())) {
            deleteFromSingleTable(query, logical);
            return flush();
        }
        Table<?> table = query.getTable();
        var selection = query.select(table.<Object>getId());
        // Lock the matching roots before inspecting their children. PostgreSQL disallows DISTINCT
        // with FOR UPDATE, so collapse duplicate IDs from joined predicates after a locking read.
        boolean lock = statements.connection().isTransactionActive();
        var plan = QueryPlan.prepare(lock ? selection.forUpdate() : selection.distinct());
        return statements.select(plan).thenCompose(rows -> {
            var ids = QueryRows.read(client, plan, rows);
            if (conditional && lock) ids = List.copyOf(new LinkedHashSet<>(ids));
            return prepare(MutationPath.root(type), ids, logical);
        }).thenCompose(ignored -> flush());
    }

    private void validate(ImmutableType type) {
        if (type.getInheritanceInfo() != null) {
            throw new UnsupportedOperationException("Deletion requires a single entity table: " + type);
        }
        if (!client.getEntityListeners(type).isEmpty()) {
            throw new UnsupportedOperationException("Transactional delete events are unsupported for " + type);
        }
    }

    private boolean logical(ImmutableType type) {
        if (mode == DeleteMode.LOGICAL && type.getLogicalDeletedInfo() == null) {
            throw new UnsupportedOperationException("No logical deletion property is declared by " + type);
        }
        return mode != DeleteMode.PHYSICAL && type.getLogicalDeletedInfo() != null;
    }

    private MutableRootQueryImpl<Table<?>> byIds(ImmutableType type, Collection<Object> ids, boolean logical) {
        var query = new MutableRootQueryImpl<Table<?>>(client, type, ExecutionPurpose.delete(QueryReason.NONE),
                FilterLevel.IGNORE_ALL);
        Table<?> table = query.getTable();
        if (logical) query.where(LogicalDeletedFilterProvider.notDeleted(table, type.getLogicalDeletedInfo()));
        var id = table.<Object>getId();
        return query.where(ids.size() == 1 ? id.eq(ids.iterator().next()) : id.in(ids));
    }

    private CompletionStage<Void> prepare(MutationPath path, List<Object> ids, boolean logical) {
        if (ids.isEmpty()) return CompletableFuture.completedFuture(null);
        var type = path.getType();
        // A batch may contain both a parent and its descendants. Overlap alone is not a cycle.
        var group = new Tuple2<>(type, Set.copyOf(ids));
        if (!active.add(group)) throw new CircularDeletionException(path, ids.getFirst());
        var entities = client.getEntityManager();
        var info = entities.getDissociationInfo(type);
        if (info != null) {
            for (var prop : info.getProps()) {
                disconnectMiddleTable(prop, false, ids, logical);
            }
        }
        CompletionStage<Void> ready = CompletableFuture.completedFuture(null);
        for (var backProp : entities.getAllBackProps(type)) {
            if (backProp.getMappedBy() != null || backProp.isRemote()) continue;
            if (backProp.isMiddleTableDefinition()) {
                disconnectMiddleTable(backProp, true, ids, logical);
            } else if (backProp.isColumnDefinition()) {
                ready = ready.thenCompose(ignored -> disconnectChildren(path, backProp, ids, logical));
            }
        }
        return ready.thenRun(() -> {
            active.remove(group);
            deleteFromSingleTable(byIds(type, ids, logical), logical);
        });
    }

    private void disconnectMiddleTable(ImmutableProp prop, boolean inverse, List<Object> ids, boolean logical) {
        var operator = new ReactiveMiddleTableOperator(client, AssociationType.of(prop), inverse);
        var sql = operator.disconnect(ids, logical);
        if (sql != null) mutations.add(new Mutation(AffectedTable.of(prop), sql.build()));
    }

    private CompletionStage<Void> disconnectChildren(
            MutationPath path, ImmutableProp backProp, List<Object> ids, boolean parentLogical
    ) {
        var action = ReactiveChildTableOperator.dissociation(
                client, actions.getOrDefault(backProp, backProp.getDissociateAction())
        );
        if (action == DissociateAction.LAX) return CompletableFuture.completedFuture(null);
        var child = path.backFrom(backProp);
        var type = child.getType();
        if (action == DissociateAction.SET_NULL) {
            validate(type);
            var sql = ReactiveChildTableOperator.setNull(client, backProp, ids, parentLogical);
            mutations.add(new Mutation(AffectedTable.of(type), sql.build()));
            return CompletableFuture.completedFuture(null);
        }
        boolean checking = action == DissociateAction.CHECK;
        if (!checking) validate(type);
        boolean logical = (checking ? type.getLogicalDeletedInfo() != null : logical(type)) &&
                (parentLogical || !backProp.isTargetForeignKeyReal(client.getMetadataStrategy()));
        var plan = ReactiveChildTableOperator.findDisconnectingIds(
                client, backProp, ids, checking, logical, statements.connection().isTransactionActive()
        );
        return statements.select(plan).thenCompose(rows -> {
            if (rows.rows().isEmpty()) return CompletableFuture.completedFuture(null);
            if (checking) {
                throw new SaveException.CannotDissociateTarget(child, "Cannot dissociate target of " + backProp);
            }
            return prepare(child, QueryRows.read(client, plan, rows), logical);
        });
    }

    private void deleteFromSingleTable(MutableRootQueryImpl<?> query, boolean logical) {
        var type = query.getType();
        var table = type.getTableName(client.getMetadataStrategy());
        var dialect = client.getDialect();
        var sql = MutationQuerySupport.render(query, List.of(), (builder, alias) -> {
            if (logical) {
                builder.sql("update ").sql(table).sql(" ").sql(alias)
                        .sql(" set ").logicalDeleteAssignment(type.getLogicalDeletedInfo(), null, null);
            } else {
                builder.sql("delete");
                if (dialect.isDeletedAliasRequired()) builder.sql(" ").sql(alias);
                builder.from().sql(table).sql(dialect.isDeleteNeedsAsKeyword() ? " as " : " ").sql(alias);
            }
        });
        mutations.add(new Mutation(AffectedTable.of(type), sql));
    }

    private CompletionStage<DeleteResult> flush() {
        if (mutations.isEmpty()) return CompletableFuture.completedFuture(new DeleteResult(Map.of()));
        // Only record invalidation after every reference check has passed, before the first actual write.
        return statements.mutate(client, this::executeMutations);
    }

    private CompletionStage<DeleteResult> executeMutations() {
        Map<AffectedTable, Integer> counts = new LinkedHashMap<>();
        CompletionStage<Void> done = CompletableFuture.completedFuture(null);
        for (var mutation : mutations) {
            var sql = mutation.sql();
            done = done.thenCompose(ignored -> statements.update(
                    sql.get_1(), sql.get_3(), sql.get_2(), ExecutionPurpose.delete(QueryReason.NONE)
            ).thenAccept(count -> {
                if (count != 0) counts.merge(mutation.table(), count, Math::addExact);
            }));
        }
        return done.thenApply(ignored -> new DeleteResult(counts));
    }
}
