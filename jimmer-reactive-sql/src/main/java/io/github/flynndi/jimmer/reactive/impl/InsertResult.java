package io.github.flynndi.jimmer.reactive.impl;

import java.util.LinkedHashMap;
import java.util.Map;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.ast.mutation.AffectedTable;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.jspecify.annotations.Nullable;

final class InsertResult {

    private InsertResult() {
    }

    record ParentId(ImmutableProp prop, Object value, Object entity) {
    }

    // No draft can escape across an asynchronous boundary.
    static <E> SimpleSaveResult<E> finish(E original, Object id, @Nullable ParentId parent) {
        return finish(original, id, parent, null);
    }

    static <E> SimpleSaveResult<E> finish(E original, Object id, @Nullable ParentId parent, @Nullable E returned) {
        var counts = new LinkedHashMap<AffectedTable, Integer>();
        E modified = Internal.requiresNewDraftContext(ctx -> {
            E base = returned != null ? returned : original;
            DraftSpi draft = ctx.toDraftObject(base);
            if (parent != null) {
                draft.__set(parent.prop().getId(), parent.entity());
                assign((DraftSpi) draft.__get(parent.prop().getId()), parent.value(), counts);
            }
            assign(draft, id, counts);
            return ctx.resolveObject(base);
        });
        return new SimpleSaveResult<>(counts, original, modified);
    }

    private static void assign(DraftSpi draft, Object id, Map<AffectedTable, Integer> counts) {
        var type = draft.__type();
        draft.__set(type.getIdProp().getId(), id);
        counts.merge(AffectedTable.of(type), 1, Integer::sum);
    }
}
