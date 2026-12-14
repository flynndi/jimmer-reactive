package io.github.flynndi.jimmer.reactive.runtime;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.meta.impl.DatabaseIdentifiers;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;

/** Relation identity is the PostgreSQL OID or the physical (schema, table) pair from the catalog. */
final class DatabaseMetadata {

    private DatabaseMetadata() {
    }

    static CompletionStage<Map<String, Table>> read(ReactiveConnection connection, DatabaseProduct product, Set<String> names) {
        if (product == DatabaseProduct.POSTGRESQL)
            return PostgresDatabaseMetadata.read(connection, names);
        Map<String, Table> tables = new HashMap<>();
        CompletionStage<Void> stage = CompletableFuture.completedFuture(null);
        for (String mapping : names) {
            stage = stage.thenCompose(ignored -> CatalogQuery.read(connection, product, mapping).thenAccept(rows -> {
                for (var row : rows.rows()) {
                    var key = new Relation((String) row.get(0), (String) row.get(1));
                    var table = tables.computeIfAbsent(mapping,
                            name -> new Table(product, key, key.toString(), "CI".equals(row.get(9))));
                    if (!table.id.equals(key))
                        throw new IllegalArgumentException("Ambiguous table " + mapping);
                    var target = new Relation((String) row.get(7), (String) row.get(8));
                    table.add((String) row.get(2), "YES".equals(row.get(3)) || "Y".equals(row.get(3)),
                            (String) row.get(4), (String) row.get(5), target, target.toString(), (String) row.get(6));
                }
            }));
        }
        return stage.thenApply(ignored -> tables);
    }

    static String identifier(String mapping, DatabaseProduct product) {
        var raw = DatabaseIdentifiers.rawIdentifier(mapping);
        if (!raw.equals(mapping)) {
            String quote = mapping.substring(mapping.length() - 1);
            return raw.replace(quote + quote, quote);
        }
        return switch (product) {
            case POSTGRESQL -> raw.toLowerCase(Locale.ROOT);
            case ORACLE, H2 -> raw.toUpperCase(Locale.ROOT);
            default -> raw;
        };
    }

    private record Relation(String schema, String name) {
        @Override
        public String toString() {
            return schema + "." + name;
        }
    }

    static final class Table {
        final DatabaseProduct product;
        final Object id;
        final String name;
        final boolean ignoreCase;
        final Map<String, Boolean> columns = new HashMap<>();
        final Set<String> primaryKey = new LinkedHashSet<>();
        final Map<String, ForeignKey> foreignKeys = new LinkedHashMap<>();

        Table(DatabaseProduct product, Object id, String name, boolean ignoreCase) {
            this.product = product;
            this.id = id;
            this.name = name;
            this.ignoreCase = ignoreCase;
        }

        String identifier(String mapping) {
            return physical(DatabaseMetadata.identifier(mapping, product));
        }

        private String physical(String column) {
            return ignoreCase ? column.toUpperCase(Locale.ROOT) : column;
        }

        void add(String column, boolean nullable, String kind, String constraint,
                Object targetId, String target, String referenced) {
            if (column == null)
                return;
            column = physical(column);
            columns.put(column, nullable);
            if ("p".equals(kind)) {
                primaryKey.add(column);
            } else if ("f".equals(kind)) {
                var key = foreignKeys.computeIfAbsent(constraint,
                        name -> new ForeignKey(name, targetId, target, new LinkedHashMap<>()));
                key.columns.put(column, physical(referenced));
            }
        }
    }

    record ForeignKey(String name, Object targetId, String target, Map<String, String> columns) {
    }
}
