package io.github.flynndi.jimmer.reactive.impl;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.OneToMany;
import org.babyfish.jimmer.sql.ast.impl.mutation.InsertPlan;
import org.babyfish.jimmer.sql.ast.impl.AstContext;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.impl.render.ComparisonPredicates;
import org.babyfish.jimmer.sql.ast.impl.value.ValueGetter;
import org.babyfish.jimmer.sql.ast.mutation.AffectedTable;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.meta.SingleColumn;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.SqlBuilder;
import org.jspecify.annotations.Nullable;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

/** One loaded inverse FK collection. All child insert shapes are checked before writing the root. */
record ChildSaves<E>(
        E original, E root, ImmutableProp list, List<Child> children, Set<Long> retained,
        AssociatedSaveMode mode, ReactiveJSqlClientImplementor client
) {
    private record Child(ImmutableSpi entity, @Nullable InsertPlan insert) {}

    static <E> @Nullable ChildSaves<E> prepare(ReactiveJSqlClientImplementor client, E original, ReactiveSaveOptions options) {
        var owner = (ImmutableSpi) original;
        ImmutableProp list = null;
        for (var prop : owner.__type().getProps().values()) {
            if (prop.isReferenceList(TargetLevel.ENTITY) && owner.__isLoaded(prop.getId())) {
                if (list != null || prop.getPrimaryAnnotationType() != OneToMany.class || prop.isRemote() ||
                        prop.getMappedBy() == null || !prop.getMappedBy().isColumnDefinition()) {
                    throw new UnsupportedOperationException("Unsupported child association " + prop);
                }
                list = prop;
            }
        }
        if (list == null) {
            return null;
        }
        var fk = list.getMappedBy();
        var mode = options.associatedMode();
        if (mode != AssociatedSaveMode.APPEND && !(mode == AssociatedSaveMode.REPLACE && fk.isNullable() &&
                fk.getDissociateAction() == DissociateAction.SET_NULL)) {
            throw new UnsupportedOperationException("Expected APPEND or a nullable SET_NULL association for REPLACE: " + list);
        }
        var type = list.getTargetType();
        if (!(client.getDialect() instanceof PostgresDialect) || type.getLogicalDeletedInfo() != null ||
                type.getInheritanceInfo() != null || type.getVersionProp() != null || !type.getMappedIds().isEmpty() ||
                !(fk.getStorage(client.getMetadataStrategy()) instanceof SingleColumn) ||
                Classes.boxTypeOf(type.getIdProp().getReturnClass()) != Long.class ||
                Classes.boxTypeOf(owner.__type().getIdProp().getReturnClass()) != Long.class ||
                client.getScalarProvider(type.getIdProp()) != null || client.getScalarProvider(owner.__type().getIdProp()) != null) {
            throw new UnsupportedOperationException("Expected single bigint parent and child keys for " + list);
        }

        var retained = new LinkedHashSet<Long>();
        var children = new ArrayList<Child>();
        var placeholder = Internal.produce(owner.__type(), null, true, draft -> {});
        for (Object item : (List<?>) owner.__get(list.getId())) {
            var child = (ImmutableSpi) item;
            if (child.__type() != type) {
                throw new UnsupportedOperationException("Unsupported child type " + child.__type());
            }
            if (child.__isLoaded(type.getIdProp().getId())) {
                if (!ImmutableObjects.isIdOnly(child) || !retained.add((Long) child.__get(type.getIdProp().getId()))) {
                    throw new UnsupportedOperationException("Expected a distinct ID-only existing child for " + list);
                }
                children.add(new Child(child, null));
                continue;
            }
            for (var prop : type.getProps().values()) {
                if (prop.isAssociation(TargetLevel.ENTITY) && child.__isLoaded(prop.getId())) {
                    throw new UnsupportedOperationException("The child back-reference is supplied by its parent: " + prop);
                }
            }
            ImmutableSpi pending = edit(child, d -> d.__set(fk.getId(), placeholder));
            children.add(new Child(child, InsertPlan.prepare(client, pending, fk)));
        }
        if (mode == AssociatedSaveMode.REPLACE || children.size() > retained.size()) {
            ReactiveSaveOptions.validateEntityListeners(client, type);
        }
        var prop = list;
        return new ChildSaves<>(original, edit(original, d -> d.__unload(prop.getId())), prop,
                List.copyOf(children), Set.copyOf(retained), mode, client);
    }

    CompletionStage<SimpleSaveResult<E>> finish(StatementExecution statements, SimpleSaveResult<E> saved) {
        if (!saved.isAccepted()) {
            return CompletableFuture.completedFuture(new SimpleSaveResult<>(saved.getAffectedRowCountMap(), original, original, false));
        }
        var parent = (ImmutableSpi) saved.getModifiedEntity();
        long parentId = (Long) parent.__get(parent.__type().getIdProp().getId());
        CompletionStage<Set<Long>> oldIds = mode == AssociatedSaveMode.REPLACE || !retained.isEmpty() ?
                lockForReplacement(statements, parentId).thenCompose(ignored -> oldIds(statements, parentId)) :
                CompletableFuture.completedFuture(Set.of());
        return oldIds.thenCompose(old -> {
            if (!old.containsAll(retained)) {
                throw new IllegalArgumentException("Existing children must already belong to the parent for " + list);
            }
            var stale = new LinkedHashSet<>(old);
            stale.removeAll(retained);
            var modified = new ArrayList<ImmutableSpi>(children.size());
            Object backReference = ImmutableObjects.makeIdOnly(parent.__type(), parentId);
            CompletionStage<Void> stage = CompletableFuture.completedFuture(null);
            for (var child : children) {
                stage = stage.thenCompose(ignored -> saveChild(statements, child, parentId, backReference)
                        .thenAccept(modified::add));
            }
            return stage.thenCompose(ignored -> detach(statements, parentId, stale)).thenApply(detached -> {
                var counts = new LinkedHashMap<>(saved.getAffectedRowCountMap());
                int writes = children.size() - retained.size() + detached;
                if (writes > 0) {
                    counts.merge(AffectedTable.of(list.getTargetType()), writes, Integer::sum);
                }
                E result = edit(saved.getModifiedEntity(), d -> d.__set(list.getId(), modified));
                return new SimpleSaveResult<>(counts, original, result);
            });
        });
    }

    private CompletionStage<ImmutableSpi> saveChild(StatementExecution statements, Child child, long parentId, Object backReference) {
        if (child.insert() == null) {
            return CompletableFuture.completedFuture(child.entity());
        }
        return statements.insert(child.insert().withForeignKey(parentId)).thenApply(id -> edit(child.entity(), d -> {
            d.__set(list.getTargetType().getIdProp().getId(), id);
            d.__set(list.getMappedBy().getId(), backReference);
        }));
    }

    private CompletionStage<Void> lockForReplacement(StatementExecution statements, long parentId) {
        if (mode != AssociatedSaveMode.REPLACE || !statements.connection().isTransactionActive()) {
            return CompletableFuture.completedFuture(null);
        }
        // Under READ COMMITTED read the child set in a separate statement after any lock wait.
        var query = ownershipQuery(((ImmutableSpi) root).__type());
        Table<?> table = query.getTable();
        var id = table.<Long>getId();
        query.where(id.eq(parentId));
        var plan = QueryPlan.prepare(query.select(id).forUpdate());
        return statements.select(plan).thenAccept(rows -> {
            if (rows.rows().size() != 1) {
                throw new IllegalStateException("Missing parent for " + list);
            }
        });
    }

    private CompletionStage<Set<Long>> oldIds(StatementExecution statements, long ownerId) {
        var query = ownershipQuery(list.getTargetType());
        Table<?> table = query.getTable();
        query.where(table.<Long>getAssociatedId(list.getMappedBy()).eq(ownerId));
        var plan = QueryPlan.prepare(query.select(table.<Long>getId()));
        return statements.select(plan).thenApply(result -> {
            Set<Long> ids = new LinkedHashSet<>();
            for (var row : result.rows()) {
                ids.add((Long) row.get(0));
            }
            return ids;
        });
    }

    private MutableRootQueryImpl<Table<?>> ownershipQuery(ImmutableType type) {
        return new MutableRootQueryImpl<>(client, type,
                ExecutionPurpose.command(QueryReason.TARGET_NOT_TRANSFERABLE), FilterLevel.IGNORE_ALL);
    }

    private CompletionStage<Integer> detach(StatementExecution statements, long ownerId, Set<Long> stale) {
        if (mode != AssociatedSaveMode.REPLACE || stale.isEmpty()) {
            return CompletableFuture.completedFuture(0);
        }
        var strategy = client.getMetadataStrategy();
        var type = list.getTargetType();
        var fk = list.getMappedBy().<SingleColumn>getStorage(strategy).getName();
        var sql = SqlBuilder.withVariablePositions(new AstContext(client));
        sql.sql("update ").sql(type.getTableName(strategy)).sql(" set ").sql(fk)
                .sql(" = null where ").sql(fk).sql(" = ").rawVariable(ownerId).sql(" and ");
        ComparisonPredicates.renderIn(false, false, ValueGetter.valueGetters(client, type.getIdProp()), stale, sql);
        var plan = sql.build();
        return statements.update(plan.get_1(), plan.get_3(), plan.get_2());
    }

    private static <T> T edit(T original, Consumer<DraftSpi> change) {
        return Internal.requiresNewDraftContext(ctx -> {
            change.accept(ctx.toDraftObject(original));
            return ctx.resolveObject(original);
        });
    }
}
