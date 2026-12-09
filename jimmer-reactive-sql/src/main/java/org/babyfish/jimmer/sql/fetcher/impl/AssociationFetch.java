package org.babyfish.jimmer.sql.fetcher.impl;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.sql.ManyToOne;
import org.babyfish.jimmer.sql.OneToMany;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import java.util.List;

/** One SELECT-loaded association and its zero-based position in the root projection. */
public record AssociationFetch(Field field, int batchSize, int depth, int selectionIndex) {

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
                    var candidate = describe(client, inspector.selected, i);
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

    private static @Nullable AssociationFetch describe(ReactiveJSqlClientImplementor client, Field selected, int selectionIndex) {
        var prop = selected.getProp();
        boolean parent = prop.getPrimaryAnnotationType() == ManyToOne.class && prop.isColumnDefinition();
        boolean children = prop.getPrimaryAnnotationType() == OneToMany.class &&
                prop.getMappedBy() != null && prop.getMappedBy().isColumnDefinition();
        if ((!parent && !children) || prop.isRemote() || selected.getLimit() != Integer.MAX_VALUE ||
                selected.getOffset() != 0) {
            throw unsupported(prop.toString());
        }
        var child = selected.getChildFetcher(true);
        if (child != null) {
            var nested = new Inspector(client);
            nested.visit(child);
            if (nested.hasBranches || nested.selected != null) {
                throw unsupported("nested association or type branch on " + prop);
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
                AssociationQueries.forField(client, selected);
            }
            return null;
        }
        int size = FetcherUtil.determineBatchSize(client, selected);
        return new AssociationFetch(selected, size, depth, selectionIndex);
    }

    public void setDraftProp(DraftSpi draft, Object value) {
        FetcherUtil.setDraftProp(draft, value, field);
    }

    // Use the same JOIN traversal and depth cutoff as the SQL renderer and row reader.
    private static final class Inspector extends JoinFetchFieldVisitor {

        private final ReactiveJSqlClientImplementor client;
        private @Nullable Field selected;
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
            return null;
        }

        @Override
        protected void leave(Field field, Object enterValue) {}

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
            if (!FetcherUtil.isFetchRequired(client, field)) {
                return;
            }
            if (depth != 0) {
                throw unsupported("nested association under JOIN: " + field.getProp());
            }
            if (selected != null) {
                throw unsupported("multiple associations");
            }
            selected = field;
        }
    }

    private static UnsupportedOperationException unsupported(String reason) {
        return new UnsupportedOperationException("Unsupported reactive fetch requiring additional SQL: " + reason);
    }
}
