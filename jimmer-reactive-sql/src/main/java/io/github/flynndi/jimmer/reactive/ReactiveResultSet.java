package io.github.flynndi.jimmer.reactive;

import java.util.List;

import org.jspecify.annotations.Nullable;

/** Materialized rows in driver order. */
public record ReactiveResultSet(List<Row> rows) {

    public ReactiveResultSet {
        rows = List.copyOf(rows);
    }

    @FunctionalInterface
    public interface Row {

        /** Returns the zero-based column value, or null for SQL NULL. */
        @Nullable
        Object get(int index);
    }
}
