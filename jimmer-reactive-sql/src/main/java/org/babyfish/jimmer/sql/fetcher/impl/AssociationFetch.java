package org.babyfish.jimmer.sql.fetcher.impl;

import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.sql.ManyToOne;
import org.babyfish.jimmer.sql.OneToMany;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import java.util.List;

/** A single SELECT-loaded association on the root projection. */
public record AssociationFetch(Field field, int batchSize, int depth) {

    public static @Nullable AssociationFetch describe(JSqlClientImplementor client, List<Selection<?>> selections) {
        // Jimmer can satisfy an ID-only reference from the FK. Do not silently
        // bypass a field predicate just because no secondary query is planned.
        for (var item : selections) {
            if (item instanceof FetcherSelection<?> projection) {
                checkForeignKeyFilters(projection.getFetcher());
            }
        }
        if (!FetcherUtil.hasPostFetchColumns(client, selections)) {
            return null;
        }
        if (selections.size() != 1 || !(selections.getFirst() instanceof FetcherSelection<?> selection)) {
            throw unsupported("multiple selections");
        }
        var fetcher = selection.getFetcher();
        checkBranches(fetcher);
        Field selected = null;
        for (Field field : fetcher.getFieldMap().values()) {
            if (!needsQuery(client, field)) {
                continue;
            }
            if (selected != null) {
                throw unsupported("multiple associations");
            }
            var prop = field.getProp();
            boolean parent = prop.getPrimaryAnnotationType() == ManyToOne.class && prop.isColumnDefinition();
            boolean children = prop.getPrimaryAnnotationType() == OneToMany.class &&
                    prop.getMappedBy() != null && prop.getMappedBy().isColumnDefinition();
            if ((!parent && !children) || prop.isRemote() || field.getLimit() != Integer.MAX_VALUE ||
                    field.getOffset() != 0 || JoinFetchFieldVisitor.isJoinField(field, client)) {
                throw unsupported(prop.toString());
            }
            var child = field.getChildFetcher(true);
            if (child != null) {
                checkBranches(child);
                checkForeignKeyFilters(child);
                for (Field nested : child.getFieldMap().values()) {
                    if (needsQuery(client, nested)) {
                        throw unsupported(nested.getProp().toString());
                    }
                }
            }
            selected = field;
        }
        if (selected == null) {
            return null;
        }
        int depth = 1;
        if (selected.getRecursionStrategy() != null) {
            if (!(selected.getRecursionStrategy() instanceof DefaultRecursionStrategy<?> strategy) ||
                    strategy.getDepth() == Integer.MAX_VALUE || selected.getProp().isColumnDefinition()) {
                throw unsupported("only bounded recursive collections are supported");
            }
            depth = strategy.getDepth();
        }
        int size = selected.getBatchSize();
        if (size == 0) {
            size = selected.getProp().isColumnDefinition() ? client.getDefaultBatchSize() : client.getDefaultListBatchSize();
        }
        return depth == 0 ? null : new AssociationFetch(selected, size, depth);
    }

    private static boolean needsQuery(JSqlClientImplementor client, Field field) {
        var prop = field.getProp();
        return !field.isSimpleField() || (!field.isRawId() && prop.isReference(TargetLevel.PERSISTENT) &&
                client.getFilters().getTargetFilter(prop) != null);
    }

    private static void checkForeignKeyFilters(Fetcher<?> fetcher) {
        for (var field : fetcher.getFieldMap().values()) {
            if (field.isSimpleField() && field.getFilter() != null) {
                throw new UnsupportedOperationException("Field filters on ID-only references are not supported");
            }
        }
    }

    private static void checkBranches(Fetcher<?> fetcher) {
        if (fetcher instanceof FetcherImplementor<?> impl && !impl.__getTypeBranchFetcherMap().isEmpty()) {
            throw unsupported("type branches");
        }
    }

    private static UnsupportedOperationException unsupported(String reason) {
        return new UnsupportedOperationException("Unsupported reactive fetch requiring additional SQL: " + reason);
    }
}
