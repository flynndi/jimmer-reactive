package io.github.flynndi.jimmer.reactive.impl;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.fetcher.impl.FetchTarget;
import org.babyfish.jimmer.sql.fetcher.impl.Ids;

/** Positions by owner ID for property caches and collections, or by FK for direct reference loads. */
final class AssociationIndex {

    private final FetchTarget fetch;
    private final List<?> rows;
    private final Map<Object, List<Integer>> positions = new LinkedHashMap<>();

    AssociationIndex(FetchTarget fetch, List<?> rows) {
        this(fetch, rows, false);
    }

    AssociationIndex(FetchTarget fetch, List<?> rows, boolean byOwner) {
        this.fetch = fetch;
        this.rows = rows;
        var prop = fetch.field().getProp();
        for (int i = 0; i < rows.size(); i++) {
            var row = fetch.owner((ImmutableSpi) rows.get(i));
            if (row == null) {
                continue;
            }
            Object key = !byOwner && prop.isColumnDefinition()
                    ? Ids.idOf((ImmutableSpi) row.__get(prop.getId()))
                    : Ids.idOf(row);
            if (key != null) {
                positions.computeIfAbsent(key, k -> new ArrayList<>()).add(i);
            }
        }
    }

    // Resolve every draft before returning to the asynchronous query chain.
    List<?> attach(Function<Object, Object> valueForKey) {
        return Internal.requiresNewDraftContext(ctx -> {
            positions.forEach((key, indices) -> {
                Object value = valueForKey.apply(key);
                for (int i : indices) {
                    DraftSpi draft = ctx.toDraftObject(rows.get(i));
                    fetch.setDraftProp((DraftSpi) fetch.owner(draft), value);
                }
            });
            return ctx.resolveList(rows);
        });
    }

    List<Object> keys() {
        return List.copyOf(positions.keySet());
    }
}
