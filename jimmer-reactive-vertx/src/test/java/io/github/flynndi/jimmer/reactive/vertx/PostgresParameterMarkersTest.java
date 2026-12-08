package io.github.flynndi.jimmer.reactive.vertx;

import io.vertx.pgclient.spi.PgDriver;
import io.vertx.sqlclient.SqlConnection;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PostgresParameterMarkersTest {

    @Test
    void explicitDriverControlsMarkersWithoutReadingMetadata() {
        var raw = (SqlConnection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{SqlConnection.class}, (proxy, method, args) -> fail(method.toString()));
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
                new Class<?>[]{SqlConnection.class}, (proxy, method, args) -> {
                    assertEquals("databaseMetadata", method.getName());
                    return null;
                });
        var connection = new VertxReactiveConnection(raw);
        assertEquals("select ?", connection.renderSql("select ?", List.of(8), 1));
    }

    @Test
    void preservesCastsLiteralsCommentsAndJsonOperators() {
        String first = "select '?', document ? 'name', ?::jsonb";
        String second = first + " /* ? */ from book where id = ?";
        assertEquals(
                "select '?', document ? 'name', $1::jsonb /* ? */ from book where id = $2 -- ?",
                ParameterMarkers.POSTGRES.render(
                        second + " -- ?", List.of(first.length(), second.length()), 2
                )
        );
    }

    @Test
    void usesOriginalOffsetsWhenNumberingReachesTen() {
        assertEquals(
                "select $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11",
                ParameterMarkers.POSTGRES.render(
                        "select ?,?,?,?,?,?,?,?,?,?,?", List.of(8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28), 11
                )
        );
    }

    @Test
    void sqlWithoutParametersDoesNotRequirePositions() {
        String sql = "select '?'";
        assertEquals(sql, ParameterMarkers.POSTGRES.render(sql, List.of(), 0));
        assertEquals(sql, ParameterMarkers.POSTGRES.render(sql, null, 0));
    }

    @Test
    void rejectsNullSqlEvenWithoutBindings() {
        var failure = assertThrows(NullPointerException.class, () -> ParameterMarkers.POSTGRES.render(null, null, 0));
        assertEquals("sql", failure.getMessage());
        assertThrows(NullPointerException.class, () -> ParameterMarkers.POSTGRES.render(null, List.of(1), 1));
    }

    @Test
    void rejectsIncompleteOrInvalidPositions() {
        assertThrows(IllegalArgumentException.class, () -> ParameterMarkers.POSTGRES.render("?", null, 1));
        assertThrows(IllegalArgumentException.class, () -> ParameterMarkers.POSTGRES.render("?", List.of(1), 0));
        for (var offsets : List.of(
                List.of(1), Arrays.asList(1, null), List.of(0, 3), List.of(1, 4),
                List.of(1, 1), List.of(3, 1), List.of(1, 2)
        )) {
            assertThrows(IllegalArgumentException.class, () -> ParameterMarkers.POSTGRES.render("?,?", offsets, 2));
        }
    }
}
