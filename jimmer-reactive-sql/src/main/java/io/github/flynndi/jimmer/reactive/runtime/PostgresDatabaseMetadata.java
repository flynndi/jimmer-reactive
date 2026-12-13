package io.github.flynndi.jimmer.reactive.runtime;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;

/** One catalog snapshot for every mapped relation on the caller's PostgreSQL connection. */
final class PostgresDatabaseMetadata {

    // to_regclass resolves explicit schemas, quoted names, temporary tables and search_path.
    // Pair each local FK column with the referenced column at the same constraint position.
    private static final String METADATA = """
            select x.mapping, t.oid::bigint, pg_catalog.format('%I.%I', n.nspname, t.relname),
                   a.attname::text, not (a.attnotnull or (typ.typtype = 'd' and typ.typnotnull)),
                   k.contype::text, k.conname::text, k.confrelid::bigint,
                   k.confrelid::regclass::text, target.attname::text
            from pg_catalog.unnest($1::text[]) x(mapping)
            join pg_catalog.pg_class t on t.oid = pg_catalog.to_regclass(x.mapping)
                                      and t.relkind in ('r', 'p', 'f', 'v', 'm')
            join pg_catalog.pg_namespace n on n.oid = t.relnamespace
            left join pg_catalog.pg_attribute a on a.attrelid = t.oid and a.attnum > 0 and not a.attisdropped
            left join pg_catalog.pg_type typ on typ.oid = a.atttypid
            left join pg_catalog.pg_constraint k on k.conrelid = t.oid and k.contype in ('p', 'f')
                                                 and a.attnum = any(k.conkey)
            left join pg_catalog.pg_attribute target on target.attrelid = k.confrelid
                    and target.attnum = k.confkey[pg_catalog.array_position(k.conkey, a.attnum)]
            """;

    private PostgresDatabaseMetadata() {
    }

    static CompletionStage<Map<String, Table>> read(ReactiveConnection connection, Set<String> names) {
        if (names.isEmpty())
            return CompletableFuture.completedFuture(Map.of());
        return connection.select(METADATA, List.of((Object) names.toArray(String[]::new))).thenApply(result -> {
            Map<String, Table> tables = new HashMap<>();
            for (var row : result.rows()) {
                var table = tables.computeIfAbsent((String) row.get(0),
                        key -> new Table((Long) row.get(1), (String) row.get(2)));
                String column = (String) row.get(3);
                if (column == null)
                    continue;
                table.columns.put(column, (Boolean) row.get(4));
                if ("p".equals(row.get(5))) {
                    table.primaryKey.add(column);
                } else if ("f".equals(row.get(5))) {
                    var fk = table.foreignKeys.computeIfAbsent((String) row.get(6),
                            key -> new ForeignKey(key, (Long) row.get(7), (String) row.get(8), new LinkedHashMap<>()));
                    fk.columns.put(column, (String) row.get(9));
                }
            }
            return tables;
        });
    }

    static final class Table {
        final long oid;
        final String name;
        final Map<String, Boolean> columns = new HashMap<>();
        final Set<String> primaryKey = new LinkedHashSet<>();
        final Map<String, ForeignKey> foreignKeys = new LinkedHashMap<>();

        Table(long oid, String name) {
            this.oid = oid;
            this.name = name;
        }
    }

    record ForeignKey(String name, long targetOid, String target, Map<String, String> columns) {
    }
}
