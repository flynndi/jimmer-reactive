package io.github.flynndi.jimmer.reactive.vertx;

import io.vertx.core.json.Json;
import io.vertx.sqlclient.Tuple;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.Reader;
import org.jspecify.annotations.Nullable;

import java.sql.ResultSet;
import java.sql.SQLException;

/** PostgreSQL SQL rendering with Vert.x native JSONB values. */
public class VertxPostgresDialect extends PostgresDialect {

    // Distinguish JSON strings and JSON null from ordinary SQL strings and SQL NULL.
    record Jsonb(Object value) {}

    @Override
    public Class<?> getJsonBaseType() {
        return Jsonb.class;
    }

    @Override
    public String jdbcParameter(Class<?> sqlType) {
        return sqlType == Jsonb.class ? "?::jsonb" : super.jdbcParameter(sqlType);
    }

    @Override
    public String sqlType(Class<?> elementType) {
        return elementType == Jsonb.class ? "jsonb" : super.sqlType(elementType);
    }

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

    @Override
    public Reader<?> unknownReader(Class<?> sqlType) {
        return sqlType == Jsonb.class ? JSONB_READER : super.unknownReader(sqlType);
    }

    private static final Reader<Jsonb> JSONB_READER = new Reader<>() {
        @Override
        public Jsonb read(ResultSet rs, Context ctx) throws SQLException {
            Object value = rs.getObject(ctx.col());
            return value == null ? null : new Jsonb(value);
        }

        @Override
        public void skip(Context ctx) {
            ctx.col();
        }
    };
}
