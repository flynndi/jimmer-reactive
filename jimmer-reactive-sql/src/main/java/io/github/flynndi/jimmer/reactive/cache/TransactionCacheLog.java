package io.github.flynndi.jimmer.reactive.cache;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.ast.impl.query.PaginationContextImpl;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;

/** Cache log SQL for a single data source. The framework owns the transaction and its connection. */
record TransactionCacheLog(DatabaseProduct product, Dialect dialect, String table, String source, int limit) {

    TransactionCacheLog {
        limit = Math.min(limit, dialect.getMaxInListSize());
    }

    CompletionStage<Void> verify(ReactiveConnection db) {
        if (product == DatabaseProduct.MYSQL || product == DatabaseProduct.MARIADB) {
            // Check locking syntax before DDL, without requiring access to server instrumentation.
            return db.select("select 1 from dual for update skip locked", List.of()).thenApply(ignored -> null);
        }
        return CompletableFuture.completedFuture(null);
    }

    CompletionStage<Void> initialize(ReactiveConnection db) {
        var ddl = dialect.transCacheOperatorTableDDL(table);
        // Serialize catalog checks on databases where concurrent IF NOT EXISTS can still race.
        CompletionStage<?> ready = switch (product) {
            case POSTGRESQL -> db.select("select pg_advisory_xact_lock(hashtextextended(" +
                    "'jimmer-reactive-cache-invalidation-ddl', 0))", List.of());
            case SQL_SERVER -> db.update("declare @rc int; exec @rc = sp_getapplock " +
                    "@Resource='jimmer-reactive-cache-invalidation-ddl', @LockMode='Exclusive', " +
                    "@LockOwner='Transaction'; if @rc < 0 throw 50000, 'Cannot lock cache DDL', 1;", List.of());
            default -> verify(db);
        };
        return ready.thenCompose(ignored -> db.update(ddl, List.of())).thenApply(ignored -> null);
    }

    CompletionStage<Void> recordAll(ReactiveConnection db) {
        String sql = marked(db, "insert into " + table, " (data_source) values (?)");
        return db.update(sql, List.of(source)).thenApply(ignored -> null);
    }

    CompletionStage<Object> marker(ReactiveConnection db) {
        String insert = "insert into " + table + " (data_source)";
        String values = " values (?)";
        return switch (product) {
            case MYSQL, MARIADB, ORACLE -> db.insertReturningKey(marked(db, insert, values), List.of(source), "id");
            case POSTGRESQL -> returningId(db, marked(db, insert, values + " returning id"));
            case SQL_SERVER -> returningId(db, marked(db, insert, " output inserted.id" + values));
            case H2 -> returningId(db, marked(db, "select id from final table (" + insert, values + ")"));
        };
    }

    private CompletionStage<Object> returningId(ReactiveConnection db, String sql) {
        return db.select(sql, List.of(source)).thenApply(result -> {
            var rows = result.rows();
            Object id = rows.size() == 1 ? rows.getFirst().get(0) : null;
            if (id == null)
                throw new IllegalStateException("Cache marker INSERT must return exactly one ID");
            return id;
        });
    }

    CompletionStage<Integer> insertKeys(ReactiveConnection db, List<Object> row) {
        // SQL NULL avoids sending untyped nulls through driver codecs.
        var args = new ArrayList<>();
        var values = new StringJoiner(", ");
        for (var value : row) {
            values.add(value == null ? "null" : "?");
            if (value != null)
                args.add(value);
        }
        return db.update(marked(db, "insert into " + table +
                " (data_source, entity_type, property_name, keys_json, reason)", " values (" + values + ")"), args);
    }

    CompletionStage<ReactiveResultSet> claim(ReactiveConnection db) {
        boolean oracle = product == DatabaseProduct.ORACLE;
        boolean sqlServer = product == DatabaseProduct.SQL_SERVER;
        String projection = "select id, entity_type, property_name, keys_json, reason from " + table;
        String prefix = (oracle ? "select data_source, id from " + table : projection) +
                (sqlServer ? " with (updlock, readpast, readcommittedlock)" : "") + " where data_source = ";
        var page = new PaginationContextImpl(SqlFormatter.SIMPLE, limit, 0,
                prefix + "? order by id", List.of(source), List.of(prefix.length() + 1), false);
        dialect.paginate(page);
        var plan = page.build();
        String sql = db.renderSql(plan.get_1(), plan.get_3(), plan.get_2().size());
        // Oracle forbids a locking read on a paginated view. Lock the rows selected by the ID subquery.
        if (oracle)
            sql = projection + " where (data_source, id) in (" + sql + ") order by id";
        if (!sqlServer)
            sql += " for update skip locked";
        return db.select(sql, plan.get_2());
    }

    // Each claim is already bounded by the batch size and the dialect's IN-list limit.
    CompletionStage<Integer> acknowledge(ReactiveConnection db, List<?> ids) {
        if (!db.isTransactionActive())
            return CompletableFuture
                    .failedFuture(new IllegalStateException("Cache acknowledgement requires an active transaction"));
        var args = new ArrayList<Object>(ids.size() + 1);
        args.add(source);
        args.addAll(ids);
        String sql = marked(db, "delete from " + table, " where data_source = ? and id in (" +
                String.join(", ", Collections.nCopies(ids.size(), "?")) + ")");
        return db.update(sql, args).thenApply(count -> {
            if (count != ids.size())
                throw new IllegalStateException("Expected to acknowledge " + ids.size() +
                        " cache invalidations for '" + source + "', but deleted " + count);
            return count;
        });
    }

    private static String marked(ReactiveConnection connection, String prefix, String suffix) {
        var positions = new ArrayList<Integer>();
        for (int i = 0; i < suffix.length(); i++) {
            if (suffix.charAt(i) == '?')
                positions.add(prefix.length() + i + 1);
        }
        return connection.renderSql(prefix + suffix, positions, positions.size());
    }
}
