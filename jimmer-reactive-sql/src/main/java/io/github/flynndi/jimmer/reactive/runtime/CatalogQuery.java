// Jimmer Reactive: Adapt DatabaseValidators.splitTableName to asynchronous catalog queries.
package io.github.flynndi.jimmer.reactive.runtime;

import java.util.List;
import java.util.concurrent.CompletionStage;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;

/** Bind mapped names as values. Each query pairs foreign key columns at the same constraint position. */
final class CatalogQuery {

    private static final String MYSQL = """
            select c.table_schema, c.table_name, c.column_name, c.is_nullable,
                   case when k.constraint_name = 'PRIMARY' then 'p'
                        when k.referenced_table_name is not null then 'f' end,
                   k.constraint_name, k.referenced_column_name, k.referenced_table_schema, k.referenced_table_name, 'CI'
            from information_schema.columns c
            left join information_schema.key_column_usage k
              on k.table_schema = c.table_schema and k.table_name = c.table_name and k.column_name = c.column_name
             and (k.constraint_name = 'PRIMARY' or k.referenced_table_name is not null)
            where c.table_name = ? and c.table_schema = %s
            """;

    private static final String H2 = """
            select c.table_schema, c.table_name, c.column_name, c.is_nullable,
                   case t.constraint_type when 'PRIMARY KEY' then 'p' when 'FOREIGN KEY' then 'f' end,
                   k.constraint_name, target.column_name, target.table_schema, target.table_name, 'CS'
            from information_schema.columns c
            left join information_schema.key_column_usage k
              on k.table_schema = c.table_schema and k.table_name = c.table_name and k.column_name = c.column_name
            left join information_schema.table_constraints t
              on t.constraint_schema = k.constraint_schema and t.constraint_name = k.constraint_name
            left join information_schema.referential_constraints r
              on r.constraint_schema = k.constraint_schema and r.constraint_name = k.constraint_name
            left join information_schema.key_column_usage target
              on target.constraint_schema = r.unique_constraint_schema and target.constraint_name = r.unique_constraint_name
             and target.ordinal_position = k.position_in_unique_constraint
            where c.table_name = ? and c.table_schema = %s
            """;

    private static final String ORACLE = """
            select c.owner, c.table_name, c.column_name, c.nullable,
                   case t.constraint_type when 'P' then 'p' when 'R' then 'f' end,
                   k.constraint_name, target.column_name, target.owner, target.table_name, 'CS'
            from all_tab_columns c
            left join all_cons_columns k
              on k.owner = c.owner and k.table_name = c.table_name and k.column_name = c.column_name
            left join all_constraints t
              on t.owner = k.owner and t.constraint_name = k.constraint_name
            left join all_cons_columns target
              on target.owner = t.r_owner and target.constraint_name = t.r_constraint_name and target.position = k.position
            where c.table_name = ? and c.owner = %s
            """;

    // OBJECT_ID resolves unqualified names against the user's default schema and then dbo.
    private static final String SQL_SERVER = """
            select object_schema_name(c.object_id), object_name(c.object_id), c.name,
                   case c.is_nullable when 1 then 'YES' else 'NO' end, k.kind, k.constraint_name,
                   col_name(k.target_id, k.target_column), object_schema_name(k.target_id), object_name(k.target_id),
                   case when 'a' = 'A' then 'CI' else 'CS' end
            from sys.columns c
            left join (
                select i.object_id, i.column_id, 'p' kind, p.name constraint_name,
                       cast(null as int) target_id, cast(null as int) target_column
                from sys.index_columns i join sys.indexes p
                  on p.object_id = i.object_id and p.index_id = i.index_id and p.is_primary_key = 1
                union all
                select parent_object_id, parent_column_id, 'f', object_name(constraint_object_id),
                       referenced_object_id, referenced_column_id
                from sys.foreign_key_columns
            ) k on k.object_id = c.object_id and k.column_id = c.column_id
            where c.object_id = object_id(?)
            """;

    private CatalogQuery() {
    }

    static CompletionStage<ReactiveResultSet> read(ReactiveConnection connection, DatabaseProduct product, String mapping) {
        var parts = splitTableName(mapping, product);
        if (product == DatabaseProduct.SQL_SERVER)
            return select(connection, SQL_SERVER, List.of(mapping));
        String current = switch (product) {
            case MYSQL, MARIADB -> "database()";
            case ORACLE -> "sys_context('USERENV', 'CURRENT_SCHEMA')";
            case H2 -> "current_schema";
            default -> throw new IllegalArgumentException("Unsupported database " + product);
        };
        String sql = switch (product) {
            case ORACLE -> ORACLE;
            case H2 -> H2;
            default -> MYSQL;
        };
        return select(connection, sql.formatted(parts.size() == 1 ? current : "?"), parts.reversed());
    }

    private static CompletionStage<ReactiveResultSet> select(
            ReactiveConnection connection, String sql, List<Object> args) {
        int first = sql.indexOf('?') + 1;
        var positions = args.size() == 1 ? List.of(first) : List.of(first, sql.lastIndexOf('?') + 1);
        return connection.select(connection.renderSql(sql, positions, args.size()), args);
    }

    // Preserve dots inside quoted identifiers and reject cross-catalog lookups.
    private static List<Object> splitTableName(String table, DatabaseProduct product) {
        int dot = -1;
        char quote = 0;
        for (int i = 0; i < table.length(); i++) {
            char c = table.charAt(i);
            if (quote != 0) {
                if (c == quote) {
                    if (i + 1 < table.length() && table.charAt(i + 1) == quote)
                        i++;
                    else
                        quote = 0;
                }
            } else if (c == '`' || c == '"' || c == '[') {
                quote = c == '[' ? ']' : c;
            } else if (c == '.') {
                if (dot >= 0 || i == 0 || i + 1 == table.length())
                    throw new IllegalArgumentException("Expected [schema.]table, got " + table);
                dot = i;
            }
        }
        if (quote != 0 || table.isEmpty())
            throw new IllegalArgumentException("Invalid table name " + table);
        var name = DatabaseMetadata.identifier(table.substring(dot + 1), product);
        return dot < 0 ? List.of(name) : List.of(DatabaseMetadata.identifier(table.substring(0, dot), product), name);
    }
}
