package io.github.flynndi.jimmer.reactive.runtime;

import java.sql.ResultSet;
import java.sql.SQLException;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.Reader;

/** Shared JSONB type, bind markers and snapshot reader for PostgreSQL drivers. */
public abstract class PostgresJsonDialect extends PostgresDialect {

    // Distinguish JSON strings and JSON null from ordinary SQL strings and SQL NULL.
    public record Jsonb(Object value) {
    }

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
