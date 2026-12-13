package org.babyfish.jimmer.sql.fetcher.impl;

import java.util.ArrayList;
import java.util.List;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.PropId;
import org.babyfish.jimmer.sql.ManyToOne;
import org.babyfish.jimmer.sql.OneToMany;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

/** One SELECT-loaded association and its zero-based position in the root projection. */
public record AssociationFetch(
        FetchTarget target, int depth, @Nullable AssociationFetch continuation) {

    public static @Nullable AssociationFetch describe(ReactiveJSqlClientImplementor client, List<Selection<?>> selections) {
        AssociationFetch fetch = null;
        for (int i = 0; i < selections.size(); i++) {
            if (selections.get(i) instanceof FetcherSelection<?> projection) {
                var inspector = new Inspector(client);
                inspector.visit(projection.getFetcher());
                if (inspector.selected != null) {
                    if (inspector.hasBranches) {
                        throw unsupported("type branches");
                    }
                    var candidate = describe(client, inspector, i);
                    if (candidate != null) {
                        if (fetch != null) {
                            throw unsupported("multiple associations");
                        }
                        fetch = candidate;
                    }
                }
            }
        }
        return fetch;
    }

    private static @Nullable AssociationFetch describe(ReactiveJSqlClientImplementor client, Inspector inspector,
            int selectionIndex) {
        Field selected = inspector.selected;
        var prop = selected.getProp();
        boolean parent = prop.getPrimaryAnnotationType() == ManyToOne.class && prop.isColumnDefinition();
        boolean children = prop.getPrimaryAnnotationType() == OneToMany.class &&
                prop.getMappedBy() != null && prop.getMappedBy().isColumnDefinition();
        if ((!parent && !children) || prop.isRemote() || selected.getLimit() != Integer.MAX_VALUE ||
                selected.getOffset() != 0) {
            throw unsupported(prop.toString());
        }
        AssociationFetch continuation = null;
        var child = selected.getChildFetcher(true);
        if (child != null) {
            var nested = new Inspector(client);
            nested.visit(child);
            if (nested.hasBranches || nested.selected != null &&
                    !(inspector.atJoinLimit && nested.atJoinLimit)) {
                throw unsupported("nested association or type branch on " + prop);
            }
            if (nested.selected != null) {
                // A grouped cache miss adds an owner ID before the target at execution time.
                continuation = describe(client, nested, 0);
            }
        }
        int depth = 1;
        if (selected.getRecursionStrategy() != null) {
            if (!(selected.getRecursionStrategy() instanceof DefaultRecursionStrategy<?> strategy) ||
                    strategy.getDepth() == Integer.MAX_VALUE || selected.getProp().isColumnDefinition()) {
                throw unsupported("only bounded recursive collections are supported");
            }
            depth = strategy.getDepth();
        }
        if (depth == 0) {
            // No batch will be prepared, but a field predicate must still fail before acquisition.
            if (selected.getFilter() != null) {
                AssociationQueries.forField(client, selected).createBatchQuery(List.of());
            }
            return null;
        }
        int size = FetcherUtil.determineBatchSize(client, selected);
        return new AssociationFetch(new FetchTarget(selected, selectionIndex, inspector.ownerPath, size), depth, continuation);
    }

    public Field field() {
        return target.field();
    }

    public int batchSize() {
        return target.batchSize();
    }

    public int selectionIndex() {
        return target.selectionIndex();
    }

    // Use the same JOIN traversal and depth cutoff as the SQL renderer and row reader.
    private static final class Inspector extends JoinFetchFieldVisitor {

        private final ReactiveJSqlClientImplementor client;
        private final List<PropId> path = new ArrayList<>();
        private List<PropId> ownerPath = List.of();
        private @Nullable Field selected;
        private boolean atJoinLimit;
        private boolean hasBranches;

        Inspector(ReactiveJSqlClientImplementor client) {
            super(client);
            this.client = client;
        }

        @Override
        protected Object enter(Field field) {
            if (field.getFilter() != null) {
                throw new UnsupportedOperationException("Field filters on JOIN references are not supported");
            }
            path.add(field.getProp().getId());
            return null;
        }

        @Override
        protected void leave(Field field, Object enterValue) {
            path.removeLast();
        }

        @Override
        protected Object enterTypeBranch(ImmutableType type) {
            hasBranches = true;
            return null;
        }

        @Override
        protected void visit(Field field, int depth) {
            if (field.isSimpleField() && field.getFilter() != null) {
                throw new UnsupportedOperationException("Field filters on ID-only references are not supported");
            }
            if (field.getProp().hasTransientResolver() || !FetcherUtil.isFetchRequired(client, field)) {
                return;
            }
            // visit receives a joinable field only when the SQL JOIN depth has been exhausted.
            boolean cutOff = isJoinField(field, client);
            if (depth != 0 && !cutOff) {
                throw unsupported("nested association under JOIN: " + field.getProp());
            }
            if (cutOff && field.getFilter() != null) {
                throw new UnsupportedOperationException("Field filters on JOIN references are not supported");
            }
            if (selected != null) {
                throw unsupported("multiple associations");
            }
            selected = field;
            ownerPath = List.copyOf(path);
            atJoinLimit = cutOff;
        }
    }

    private static UnsupportedOperationException unsupported(String reason) {
        return new UnsupportedOperationException("Unsupported reactive fetch requiring additional SQL: " + reason);
    }
}
