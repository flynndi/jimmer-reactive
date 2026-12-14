package io.github.flynndi.jimmer.reactive.runtime;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

class ParameterMarkersTest {

    @Test
    void preservesCastsLiteralsCommentsAndJsonOperators() {
        String first = "select '?', document ? 'name', ?::jsonb";
        String second = first + " /* ? */ from book where id = ?";
        assertEquals(
                "select '?', document ? 'name', $1::jsonb /* ? */ from book where id = $2 -- ?",
                ParameterMarkers.POSTGRES.render(
                        second + " -- ?", List.of(first.length(), second.length()), 2));
    }

    @Test
    void usesOriginalOffsetsAcrossDriverMarkerStyles() {
        assertMarkers((sql, index) -> sql.append('?'),
                "?::varbinary,?,?,?,?,?,?,?,?,?,?");
        assertMarkers(ParameterMarkers.POSTGRES,
                "$1::varbinary,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11");
        assertMarkers((sql, index) -> sql.append("@P").append(index),
                "@P0::varbinary,@P1,@P2,@P3,@P4,@P5,@P6,@P7,@P8,@P9,@P10");
        assertMarkers((sql, index) -> sql.append("@P").append(index + 1),
                "@P1::varbinary,@P2,@P3,@P4,@P5,@P6,@P7,@P8,@P9,@P10,@P11");
        assertMarkers((sql, index) -> sql.append(":P").append(index),
                ":P0::varbinary,:P1,:P2,:P3,:P4,:P5,:P6,:P7,:P8,:P9,:P10");
    }

    private static void assertMarkers(ParameterMarkers markers, String expected) {
        String first = "select '?', ?::varbinary";
        String sql = first + ",?".repeat(10);
        var positions = IntStream.range(0, 11).map(i -> first.length() + 2 * i).boxed().toList();
        assertEquals("select '?', " + expected, markers.render(sql, positions, positions.size()));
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
                List.of(1, 1), List.of(3, 1), List.of(1, 2))) {
            assertThrows(IllegalArgumentException.class, () -> ParameterMarkers.POSTGRES.render("?,?", offsets, 2));
        }
    }
}
