package io.github.flynndi.jimmer.reactive.vertx;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PostgresParameterMarkersTest {

    @Test
    void preservesCastsLiteralsCommentsAndJsonOperators() {
        String first = "select '?', document ? 'name', ?::jsonb";
        String second = first + " /* ? */ from book where id = ?";
        assertEquals(
                "select '?', document ? 'name', $1::jsonb /* ? */ from book where id = $2 -- ?",
                PostgresParameterMarkers.render(
                        second + " -- ?", List.of(first.length(), second.length()), 2
                )
        );
    }

    @Test
    void usesOriginalOffsetsWhenNumberingReachesTen() {
        assertEquals(
                "select $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11",
                PostgresParameterMarkers.render(
                        "select ?,?,?,?,?,?,?,?,?,?,?", List.of(8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28), 11
                )
        );
    }

    @Test
    void sqlWithoutParametersDoesNotRequirePositions() {
        String sql = "select '?'";
        assertEquals(sql, PostgresParameterMarkers.render(sql, List.of(), 0));
        assertEquals(sql, PostgresParameterMarkers.render(sql, null, 0));
    }

    @Test
    void rejectsNullSqlEvenWithoutBindings() {
        var failure = assertThrows(NullPointerException.class, () -> PostgresParameterMarkers.render(null, null, 0));
        assertEquals("sql", failure.getMessage());
        assertThrows(NullPointerException.class, () -> PostgresParameterMarkers.render(null, List.of(1), 1));
    }

    @Test
    void rejectsIncompleteOrInvalidPositions() {
        assertThrows(IllegalArgumentException.class, () -> PostgresParameterMarkers.render("?", null, 1));
        assertThrows(IllegalArgumentException.class, () -> PostgresParameterMarkers.render("?", List.of(1), 0));
        for (var offsets : List.of(
                List.of(1), Arrays.asList(1, null), List.of(0, 3), List.of(1, 4),
                List.of(1, 1), List.of(3, 1), List.of(1, 2)
        )) {
            assertThrows(IllegalArgumentException.class, () -> PostgresParameterMarkers.render("?,?", offsets, 2));
        }
    }
}
