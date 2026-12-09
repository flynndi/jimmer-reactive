package io.github.flynndi.jimmer.reactive;

import org.jspecify.annotations.Nullable;

import java.util.List;

/** Materialized rows in driver order. */
public record ReactiveResultSet(List<Row> rows) {

    public ReactiveResultSet {
        rows = List.copyOf(rows);
    }

    @FunctionalInterface
    public interface Row {

        /** Returns the zero-based column value, or null for SQL NULL. */
        @Nullable Object get(int index);
    }
}
