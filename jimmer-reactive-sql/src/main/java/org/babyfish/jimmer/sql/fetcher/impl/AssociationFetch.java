package org.babyfish.jimmer.sql.fetcher.impl;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.ManyToOne;
import org.babyfish.jimmer.sql.OneToMany;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import java.util.List;

/** A single SELECT-loaded association on the root projection. */
public record AssociationFetch(Field field, int batchSize, int depth) {

    public static @Nullable AssociationFetch describe(JSqlClientImplementor client, List<Selection<?>> selections) {
        for (var item : selections) {
            if (item instanceof FetcherSelection<?> projection) {
                var inspector = new Inspector(client);
                inspector.visit(projection.getFetcher());
                if (inspector.selected != null) {
                    if (selections.size() != 1) {
                        throw unsupported("multiple selections");
                    }
                    if (inspector.hasBranches) {
                        throw unsupported("type branches");
                    }
                    return describe(client, inspector.selected);
                }
            }
        }
        return null;
    }

    private static @Nullable AssociationFetch describe(JSqlClientImplementor client, Field selected) {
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
        int size = selected.getBatchSize();
        if (size == 0) {
            size = selected.getProp().isColumnDefinition() ? client.getDefaultBatchSize() : client.getDefaultListBatchSize();
        }
        return new AssociationFetch(selected, size, depth);
    }

    // Use the same JOIN traversal and depth cutoff as the SQL renderer and row reader.
    private static final class Inspector extends JoinFetchFieldVisitor {

        private final JSqlClientImplementor client;
        private @Nullable Field selected;
        private boolean hasBranches;

        Inspector(JSqlClientImplementor client) {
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
            if (!FetcherContext.isFetchRequired(client, field)) {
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
