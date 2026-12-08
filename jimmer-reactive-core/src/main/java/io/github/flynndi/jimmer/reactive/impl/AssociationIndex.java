package io.github.flynndi.jimmer.reactive.impl;

import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.fetcher.impl.Ids;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** Per-level row positions, in first-seen key order. Null foreign keys need no query. */
final class AssociationIndex {

    private final Field field;
    private final List<?> rows;
    private final Map<Object, List<Integer>> positions = new LinkedHashMap<>();

    AssociationIndex(Field field, List<?> rows) {
        this.field = field;
        this.rows = rows;
        var prop = field.getProp();
        for (int i = 0; i < rows.size(); i++) {
            var row = (ImmutableSpi) rows.get(i);
            if (row == null) {
                continue;
            }
            Object key = prop.isColumnDefinition()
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
            var prop = field.getProp().getId();
            positions.forEach((key, indices) -> {
                Object value = valueForKey.apply(key);
                for (int i : indices) {
                    DraftSpi draft = ctx.toDraftObject(rows.get(i));
                    draft.__set(prop, value);
                    if (!field.isImplicit()) {
                        draft.__show(prop, true);
                    }
                }
            });
            return ctx.resolveList(rows);
        });
    }

    List<Object> keys() {
        return List.copyOf(positions.keySet());
    }
}
