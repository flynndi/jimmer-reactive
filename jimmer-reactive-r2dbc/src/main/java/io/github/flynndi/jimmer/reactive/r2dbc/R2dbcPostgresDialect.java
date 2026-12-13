package io.github.flynndi.jimmer.reactive.r2dbc;

import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.runtime.PostgresJsonDialect;

/** Keep JSON text detached from driver buffers until statement binding. */
public class R2dbcPostgresDialect extends PostgresJsonDialect {

    @Override
    public boolean isBatchDumb() {
        // Statement.add() has no portable per-input RETURNING boundary.
        return true;
    }

    @Override
    public boolean isAnyEqualityOfArraySupported(Class<?> elementType) {
        // The driver treats JSON text as text[] and byte[][] as a multidimensional array.
        return elementType != Jsonb.class && elementType != byte[].class &&
                super.isAnyEqualityOfArraySupported(elementType);
    }

    @Override
    public @Nullable Object jsonToBaseValue(@Nullable String json) {
        return json == null ? null : new Jsonb(json);
    }

    @Override
    public @Nullable String baseValueToJson(@Nullable Object baseValue) {
        return baseValue == null ? null : (String) ((Jsonb) baseValue).value();
    }
}
