package io.github.flynndi.jimmer.reactive.vertx;

import io.vertx.core.Future;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;

import java.util.*;

/** One catalog snapshot for every mapped relation on the caller's PostgreSQL connection. */
final class PostgresDatabaseMetadata {

    // to_regclass resolves explicit schemas, quoted names, temporary tables and search_path.
    // Pair each local FK column with the referenced column at the same constraint position.
    private static final String METADATA = """
            select x.mapping, t.oid::bigint, pg_catalog.format('%I.%I', n.nspname, t.relname),
                   a.attname, not (a.attnotnull or (typ.typtype = 'd' and typ.typnotnull)),
                   k.contype::text, k.conname, k.confrelid::bigint,
                   k.confrelid::regclass::text, target.attname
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

    private PostgresDatabaseMetadata() {}

    static Future<Map<String, Table>> read(SqlConnection connection, Set<String> names) {
        if (names.isEmpty()) return Future.succeededFuture(Map.of());
        return connection.preparedQuery(METADATA).execute(Tuple.of((Object) names.toArray(String[]::new))).map(rows -> {
            Map<String, Table> tables = new HashMap<>();
            for (Row row : rows) {
                var table = tables.computeIfAbsent(row.getString(0), key -> new Table(row.getLong(1), row.getString(2)));
                String column = row.getString(3);
                if (column == null) continue;
                table.columns.put(column, row.getBoolean(4));
                if ("p".equals(row.getString(5))) {
                    table.primaryKey.add(column);
                } else if ("f".equals(row.getString(5))) {
                    var fk = table.foreignKeys.computeIfAbsent(row.getString(6),
                            key -> new ForeignKey(key, row.getLong(7), row.getString(8), new LinkedHashMap<>()));
                    fk.columns.put(column, row.getString(9));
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

    record ForeignKey(String name, long targetOid, String target, Map<String, String> columns) {}
}
