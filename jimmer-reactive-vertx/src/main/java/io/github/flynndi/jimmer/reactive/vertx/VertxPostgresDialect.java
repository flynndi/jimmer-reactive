package io.github.flynndi.jimmer.reactive.vertx;

import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.runtime.PostgresJsonDialect;
import io.vertx.core.json.Json;
import io.vertx.sqlclient.Tuple;

/** PostgreSQL SQL rendering with Vert.x native JSONB values. */
public class VertxPostgresDialect extends PostgresJsonDialect {

    @Override
    public @Nullable Object jsonToBaseValue(@Nullable String json) {
        if (json == null) {
            return null;
        }
        Object value = Json.decodeValue(json);
        return new Jsonb(value == null ? Tuple.JSON_NULL : value);
    }

    @Override
    public @Nullable String baseValueToJson(@Nullable Object baseValue) {
        if (baseValue == null) {
            return null;
        }
        Object value = ((Jsonb) baseValue).value();
        return value == Tuple.JSON_NULL ? "null" : Json.encode(value);
    }
}
