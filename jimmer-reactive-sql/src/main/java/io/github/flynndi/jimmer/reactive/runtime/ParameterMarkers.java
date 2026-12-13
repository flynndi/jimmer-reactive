package io.github.flynndi.jimmer.reactive.runtime;

import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

@FunctionalInterface
public interface ParameterMarkers {

    ParameterMarkers POSTGRES = (sql, index) -> sql.append('$').append(index + 1);

    /** Appends a marker for the zero-based parameter index. */
    void append(StringBuilder sql, int index);

    /**
     * Positions are exclusive ends of parameter fragments in the original SQL.
     * A fragment can include a dialect suffix such as {@code ?::jsonb}.
     */
    default String render(String sql, @Nullable List<Integer> positions, int parameterCount) {
        Objects.requireNonNull(sql, "sql");
        if (parameterCount == 0 && (positions == null || positions.isEmpty())) {
            return sql;
        }
        if (positions == null || positions.size() != parameterCount) {
            throw new IllegalArgumentException("Expected " + parameterCount + " parameter positions");
        }

        StringBuilder result = new StringBuilder(sql.length() + parameterCount * 2);
        int start = 0;
        int number = 0;
        for (Integer end : positions) {
            number++;
            if (end == null || end <= start || end > sql.length()) {
                throw new IllegalArgumentException("Invalid end offset for parameter " + number);
            }
            int marker = sql.lastIndexOf('?', end - 1);
            if (marker < start) {
                throw new IllegalArgumentException("Missing marker for parameter " + number);
            }
            result.append(sql, start, marker);
            append(result, number - 1);
            result.append(sql, marker + 1, end);
            start = end;
        }
        return result.append(sql, start, sql.length()).toString();
    }
}
