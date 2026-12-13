package io.github.flynndi.jimmer.reactive.vertx;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.vertx.pgclient.spi.PgDriver;
import io.vertx.sqlclient.SqlConnection;

class PostgresParameterMarkersTest {

    @Test
    void explicitDriverControlsMarkersWithoutReadingMetadata() {
        var raw = (SqlConnection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { SqlConnection.class }, (proxy, method, args) -> fail(method.toString()));
        var driver = new PgDriver() {
            @Override
            public int appendQueryPlaceholder(StringBuilder sql, int index, int current) {
                assertEquals(index, current);
                sql.append("@p").append(index);
                return index;
            }
        };
        var connection = new VertxReactiveConnection(raw, driver);
        assertEquals("select @p0::text, '?', @p1",
                connection.renderSql("select ?::text, '?', ?", List.of(14, 22), 2));
    }

    @Test
    void missingMetadataLeavesQuestionMarksIntact() {
        var raw = (SqlConnection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { SqlConnection.class }, (proxy, method, args) -> {
                    assertEquals("databaseMetadata", method.getName());
                    return null;
                });
        var connection = new VertxReactiveConnection(raw);
        assertEquals("select ?", connection.renderSql("select ?", List.of(8), 1));
    }
}
