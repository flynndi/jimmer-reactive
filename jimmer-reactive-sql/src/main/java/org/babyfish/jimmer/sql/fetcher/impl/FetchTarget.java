package org.babyfish.jimmer.sql.fetcher.impl;

import java.util.ArrayList;
import java.util.List;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.PropId;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

/** Identifies a field on a projected entity or one of its joined references. */
public record FetchTarget(Field field, int selectionIndex, List<PropId> ownerPath, int batchSize) {

    public @Nullable ImmutableSpi owner(@Nullable ImmutableSpi row) {
        for (var id : ownerPath) {
            if (row == null)
                return null;
            row = (ImmutableSpi) row.__get(id);
        }
        return row;
    }

    public void setDraftProp(DraftSpi draft, Object value) {
        FetcherUtil.setDraftProp(draft, value, field);
    }

    public static List<FetchTarget> transientFields(ReactiveJSqlClientImplementor client, List<Selection<?>> selections) {
        var targets = new ArrayList<FetchTarget>();
        for (int i = 0; i < selections.size(); i++) {
            if (!(selections.get(i) instanceof FetcherSelection<?> projection))
                continue;
            int column = i;
            new JoinFetchFieldVisitor(client) {
                final List<PropId> path = new ArrayList<>();
                int branches;

                @Override
                protected Object enter(Field field) {
                    path.add(field.getProp().getId());
                    return null;
                }

                @Override
                protected void leave(Field field, Object state) {
                    path.removeLast();
                }

                @Override
                protected Object enterTypeBranch(ImmutableType type) {
                    branches++;
                    return null;
                }

                @Override
                protected void leaveTypeBranch(ImmutableType type, Object state) {
                    branches--;
                }

                @Override
                protected void visit(Field field, int depth) {
                    if (!field.getProp().hasTransientResolver())
                        return;
                    if (branches != 0 || field.getFilter() != null || field.getLimit() != Integer.MAX_VALUE ||
                            field.getOffset() != 0 || field.getRecursionStrategy() != null) {
                        throw new UnsupportedOperationException(
                                "Unsupported transient fetch configuration on " + field.getProp());
                    }
                    targets.add(
                            new FetchTarget(field, column, List.copyOf(path), FetcherUtil.determineBatchSize(client, field)));
                }
            }.visit(projection.getFetcher());
        }
        return targets;
    }
}
