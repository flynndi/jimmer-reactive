package io.github.flynndi.jimmer.reactive.impl;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.Consumer;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.OneToMany;
import org.babyfish.jimmer.sql.ast.impl.mutation.GeneratedIds;
import org.babyfish.jimmer.sql.ast.impl.mutation.InsertPlan;
import org.babyfish.jimmer.sql.ast.mutation.AffectedTable;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.meta.SingleColumn;
import org.babyfish.jimmer.sql.runtime.MutationPath;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

/** One loaded inverse FK collection. Intercepted child shapes depend on the saved parent ID. */
record ChildSaves<E>(
        E original, E root, ImmutableProp list, List<Child> children, Set<Long> retained,
        AssociatedSaveMode mode, ReactiveChildTableOperator table) {
    private record Child(
            ImmutableSpi entity, @Nullable InsertPlan insert,
            @Nullable BiFunction<StatementExecution, Object, CompletionStage<SimpleSaveResult<ImmutableSpi>>> update) {
    }

    static <E> @Nullable ChildSaves<E> prepare(QueryExecution execution, E original, ReactiveSaveOptions options) {
        var client = execution.client();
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
        var action = mode == AssociatedSaveMode.REPLACE ? dissociation(client, list) : DissociateAction.LAX;
        if (mode != AssociatedSaveMode.APPEND && mode != AssociatedSaveMode.MERGE && mode != AssociatedSaveMode.REPLACE ||
                action == DissociateAction.SET_NULL && !fk.isNullable()) {
            throw new UnsupportedOperationException("Unsupported child save mode or dissociation action for " + list);
        }
        var type = list.getTargetType();
        if (action == DissociateAction.DELETE) {
            boolean hasDependents = client.getEntityManager().getAllBackProps(type).stream()
                    .anyMatch(back -> !back.isRemote() && back.getMappedBy() == null);
            if (hasDependents || type.getProps().values().stream().anyMatch(ImmutableProp::isMiddleTableDefinition)) {
                throw new UnsupportedOperationException("Only leaf children can be deleted upon dissociation: " + type);
            }
        }
        if (type.getLogicalDeletedInfo() != null && action != DissociateAction.DELETE ||
                type.getInheritanceInfo() != null || type.getVersionProp() != null || !type.getMappedIds().isEmpty() ||
                !(fk.getStorage(client.getMetadataStrategy()) instanceof SingleColumn) ||
                Classes.boxTypeOf(type.getIdProp().getReturnClass()) != Long.class ||
                Classes.boxTypeOf(owner.__type().getIdProp().getReturnClass()) != Long.class ||
                client.getScalarProvider(type.getIdProp()) != null
                || client.getScalarProvider(owner.__type().getIdProp()) != null) {
            throw new UnsupportedOperationException("Expected single bigint parent and child keys for " + list);
        }

        var retained = new LinkedHashSet<Long>();
        var children = new ArrayList<Child>();
        boolean intercepted = client.getDraftInterceptor(type) != null;
        var placeholder = Internal.produce(owner.__type(), null, true, draft -> {
        });
        for (Object item : (List<?>) owner.__get(list.getId())) {
            var child = (ImmutableSpi) item;
            if (child.__type() != type) {
                throw new UnsupportedOperationException("Unsupported child type " + child.__type());
            }
            for (var prop : type.getProps().values()) {
                if (prop.isAssociation(TargetLevel.ENTITY) && child.__isLoaded(prop.getId())) {
                    throw new UnsupportedOperationException("The child back-reference is supplied by its parent: " + prop);
                }
            }
            if (child.__isLoaded(type.getIdProp().getId())) {
                if (!retained.add((Long) child.__get(type.getIdProp().getId()))) {
                    throw new IllegalArgumentException("Duplicate child ID for " + list);
                }
                if (ImmutableObjects.isIdOnly(child)) {
                    children.add(new Child(child, null, null));
                } else if (mode == AssociatedSaveMode.MERGE) {
                    var command = new ReactiveSimpleEntitySaveCommandImpl<>(execution, child,
                            options.withMode(SaveMode.UPDATE_ONLY));
                    if (intercepted) {
                        // Saver.setBackReference runs after the parent ID is known, before child interception.
                        children.add(new Child(child, null, (statements, parent) -> {
                            var input = edit(child, d -> d.__set(fk.getId(), parent));
                            return command.prepare(input, null, fk).write().apply(statements);
                        }));
                    } else {
                        var plan = command.prepare(child, null);
                        children.add(new Child(child, null, (statements, parent) -> plan.write().apply(statements)));
                    }
                } else {
                    throw new UnsupportedOperationException("Expected an ID-only existing child for " + list);
                }
            } else if (intercepted) {
                children.add(new Child(child, null, null));
            } else {
                ImmutableSpi pending = edit(child, d -> d.__set(fk.getId(), placeholder));
                children.add(new Child(child, InsertPlan.prepare(client, pending, fk), null));
            }
        }
        boolean observesWrites = (action == DissociateAction.DELETE || action == DissociateAction.SET_NULL ||
                children.size() > retained.size() || children.stream().anyMatch(child -> child.update() != null) ||
                !retained.isEmpty() && isTransferable(client, list)) &&
                client.hasTransactionListeners(type);
        var prop = list;
        return new ChildSaves<>(original, edit(original, d -> d.__unload(prop.getId())), prop,
                List.copyOf(children), Collections.unmodifiableSet(retained), mode,
                new ReactiveChildTableOperator(client, list, action, observesWrites));
    }

    boolean requiresGeneratedKeys() {
        return children.stream().anyMatch(child -> GeneratedIds.requiresKey(table.client(), child.entity()));
    }

    static DissociateAction dissociation(ReactiveJSqlClientImplementor client, ImmutableProp list) {
        return ReactiveChildTableOperator.dissociation(client, list.getMappedBy().getDissociateAction());
    }

    static boolean isTransferable(ReactiveJSqlClientImplementor client, ImmutableProp list) {
        return switch (list.getTargetTransferMode()) {
            case ALLOWED -> true;
            case NOT_ALLOWED -> false;
            default -> client.isTargetTransferable();
        };
    }

    CompletionStage<SimpleSaveResult<E>> finish(StatementExecution statements, SimpleSaveResult<E> saved) {
        if (!saved.isAccepted()) {
            return CompletableFuture
                    .completedFuture(new SimpleSaveResult<>(saved.getAffectedRowCountMap(), original, original, false));
        }
        var parent = (ImmutableSpi) saved.getModifiedEntity();
        long parentId = (Long) parent.__get(parent.__type().getIdProp().getId());
        var oldIds = table.existingChildren(statements, parentId, retained, mode == AssociatedSaveMode.REPLACE);
        return oldIds.thenCompose(old -> {
            var stale = new LinkedHashSet<>(old);
            stale.removeAll(retained);
            var path = MutationPath.root(parent.__type()).to(list);
            if (table.action() == DissociateAction.CHECK && !stale.isEmpty()) {
                throw new SaveException.CannotDissociateTarget(path, "Cannot dissociate children of " + list + ": " + stale);
            }
            var moved = new LinkedHashSet<>(retained);
            moved.removeAll(old);
            return table.transfer(statements, parentId, path, moved)
                    .thenCompose(transferred -> writeChildren(statements, saved, parentId, old, transferred, stale));
        });
    }

    ImmutableSpi withChildren(E processedRoot) {
        var childList = ((ImmutableSpi) original).__get(list.getId());
        return edit((ImmutableSpi) processedRoot, draft -> draft.__set(list.getId(), childList));
    }

    private CompletionStage<SimpleSaveResult<E>> writeChildren(StatementExecution statements, SimpleSaveResult<E> saved,
            long parentId, Set<Long> old, Set<Long> transferred, Set<Long> stale) {
        // Validate the entire patch before scheduling the first async insert.
        for (var child : children) {
            if (child.update() != null) {
                var id = (Long) child.entity().__get(list.getTargetType().getIdProp().getId());
                if (!old.contains(id) && !transferred.contains(id)) {
                    throw new IllegalArgumentException("Missing child " + list + " with ID " + id);
                }
            }
        }
        var counts = new LinkedHashMap<>(saved.getAffectedRowCountMap());
        var modified = new ArrayList<ImmutableSpi>(children.size());
        var parent = (ImmutableSpi) saved.getModifiedEntity();
        Object backReference = ImmutableObjects.makeIdOnly(parent.__type(), parentId);
        var inserts = interceptedChildren(backReference).iterator();
        CompletionStage<Void> stage = CompletableFuture.completedFuture(null);
        for (var child : children) {
            if (child.insert() == null && !child.entity().__isLoaded(list.getTargetType().getIdProp().getId())) {
                var input = inserts.next();
                stage = stage.thenCompose(ignored -> {
                    var plan = InsertPlan.prepare(table.client(), input);
                    return statements.insert(plan).thenAccept(id -> {
                        var inserted = edit(input, draft -> draft.__set(plan.idProp().getId(), id));
                        if (table.trigger())
                            ReactiveMutationTrigger.fire(statements, table.client(), null, inserted);
                        modified.add(inserted);
                    });
                });
                continue;
            }
            if (child.insert() == null) {
                var id = (Long) child.entity().__get(list.getTargetType().getIdProp().getId());
                if (!old.contains(id) && !transferred.contains(id)) {
                    continue;
                }
                if (child.update() != null) {
                    stage = stage.thenCompose(ignored -> child.update().apply(statements, backReference).thenAccept(result -> {
                        if (!result.isAccepted()) {
                            throw new IllegalStateException("Child update rejected for " + list + " with ID " + id);
                        }
                        result.getAffectedRowCountMap().forEach((target, count) -> counts.merge(target, count, Integer::sum));
                        modified.add(edit(result.getModifiedEntity(),
                                draft -> draft.__set(list.getMappedBy().getId(), backReference)));
                    }));
                    continue;
                }
            }
            stage = stage.thenCompose(ignored -> saveChild(statements, child, parentId, backReference)
                    .thenAccept(modified::add));
        }
        return stage.thenCompose(ignored -> table.disconnect(statements, parentId, stale, retained, modified))
                .thenApply(detached -> {
                    int writes = children.size() - retained.size() + transferred.size() + detached;
                    if (writes > 0) {
                        counts.merge(AffectedTable.of(list.getTargetType()), writes, Integer::sum);
                    }
                    E result = edit(saved.getModifiedEntity(), d -> d.__set(list.getId(), modified));
                    return new SimpleSaveResult<>(counts, original, result);
                });
    }

    private List<ImmutableSpi> interceptedChildren(Object backReference) {
        var client = table.client();
        var type = list.getTargetType();
        if (client.getDraftInterceptor(type) == null)
            return List.of();
        var fk = list.getMappedBy().getId();
        var inputs = new ArrayList<ImmutableSpi>();
        for (var child : children) {
            if (!child.entity().__isLoaded(type.getIdProp().getId())) {
                inputs.add(edit(child.entity(), draft -> draft.__set(fk, backReference)));
            }
        }
        var results = SaveInterceptors.inserts(client, inputs);
        for (var result : results) {
            checkBackReference(result, list.getMappedBy(), backReference);
        }
        return results;
    }

    static void checkBackReference(ImmutableSpi child, ImmutableProp fk, Object parent) {
        if (!child.__isLoaded(fk.getId()) || !parent.equals(child.__get(fk.getId()))) {
            throw new IllegalArgumentException("DraftInterceptor cannot change " + fk);
        }
    }

    private CompletionStage<ImmutableSpi> saveChild(StatementExecution statements, Child child, long parentId,
            Object backReference) {
        if (child.insert() == null) {
            return CompletableFuture.completedFuture(child.entity());
        }
        return statements.insert(child.insert().withForeignKey(parentId)).thenApply(id -> {
            var inserted = edit(child.entity(), d -> {
                d.__set(list.getTargetType().getIdProp().getId(), id);
                d.__set(list.getMappedBy().getId(), backReference);
            });
            if (table.trigger())
                ReactiveMutationTrigger.fire(statements, table.client(), null, inserted);
            return inserted;
        });
    }

    private static <T> T edit(T original, Consumer<DraftSpi> change) {
        return Internal.requiresNewDraftContext(ctx -> {
            change.accept(ctx.toDraftObject(original));
            return ctx.resolveObject(original);
        });
    }
}
