package io.github.flynndi.jimmer.reactive.cache;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.ast.impl.query.PaginationContextImpl;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;

/** SQL used only inside the caller's transaction. A pool session ID alone cannot identify a transaction. */
record TransactionCacheLog(DatabaseProduct product, Dialect dialect, String table, String source, int limit) {

    TransactionCacheLog {
        limit = Math.min(limit, dialect.getMaxInListSize());
    }

    private static final String TRANSACTION_EVENT = "(select concat(e.thread_id, ':', e.event_id) " +
            "from performance_schema.events_transactions_current e " +
            "join performance_schema.threads t on t.thread_id = e.thread_id " +
            "where t.processlist_id = connection_id() and e.state = 'ACTIVE')";

    CompletionStage<Void> verify(ReactiveConnection db) {
        if (product == DatabaseProduct.MYSQL || product == DatabaseProduct.MARIADB) {
            // Check the server's locking syntax before creating any table, even without a configured version.
            return transaction(db, "select " + transactionId() + " from dual for update skip locked")
                    .thenApply(ignored -> null);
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

    private String transactionId() {
        return switch (product) {
            case POSTGRESQL -> "pg_current_xact_id()::text";
            case MYSQL, MARIADB -> TRANSACTION_EVENT;
            case SQL_SERVER -> "convert(varchar(32), current_transaction_id())";
            case ORACLE -> "dbms_transaction.local_transaction_id";
            case H2 -> "cast(transaction_id() as varchar)";
        };
    }

    private CompletionStage<String> transaction(ReactiveConnection db, String sql) {
        return db.select(sql, List.of()).thenApply(result -> {
            Object id = result.rows().getFirst().get(0);
            if (id == null)
                throw new IllegalStateException("Transaction cache requires a current transaction ID on " + product +
                        (product == DatabaseProduct.MYSQL || product == DatabaseProduct.MARIADB
                                ? ". Enable performance_schema transaction instrumentation and events_transactions_current"
                                : ""));
            return id.toString();
        });
    }

    record Marker(Object id, String transaction) {
    }

    CompletionStage<Marker> marker(ReactiveConnection db) {
        String insert = "insert into " + table + " (data_source)";
        String values = " values (?)";
        if (product == DatabaseProduct.MYSQL || product == DatabaseProduct.MARIADB || product == DatabaseProduct.ORACLE) {
            // Oracle assigns an ID lazily. Ask for one before sending any work to the caller.
            String select = product == DatabaseProduct.ORACLE ? "select dbms_transaction.local_transaction_id(true) from dual"
                    : "select " + transactionId();
            return transaction(db, select)
                    .thenCompose(tx -> db.insertReturningKey(marked(db, insert, values), List.of(source), "id")
                            .thenApply(id -> new Marker(id, tx)));
        }
        String sql = switch (product) {
            case POSTGRESQL -> marked(db, insert, values + " returning id, " + transactionId());
            case SQL_SERVER -> marked(db, insert, " output inserted.id, " + transactionId() + values);
            case H2 -> marked(db, "select id, " + transactionId() + " from final table (" + insert, values + ")");
            default -> throw new UnsupportedOperationException("Transaction cache requires generated keys on " + product);
        };
        return db.select(sql, List.of(source)).thenApply(result -> {
            var row = result.rows().getFirst();
            return new Marker(row.get(0), Objects.requireNonNull((String) row.get(1)));
        });
    }

    CompletionStage<Integer> insertKeys(ReactiveConnection db, List<Object> row, @Nullable String transaction) {
        // SQL NULL avoids sending untyped nulls through driver codecs.
        var args = new ArrayList<>();
        var values = new StringJoiner(", ");
        for (var value : row) {
            values.add(value == null ? "null" : "?");
            if (value != null)
                args.add(value);
        }
        String suffix;
        if (transaction == null) {
            suffix = " values (" + values + ")";
        } else {
            // A late callback must never add keys to another transaction on the same connection.
            suffix = " select " + values + (product == DatabaseProduct.ORACLE ? " from dual" : "")
                    + " where " + transactionId() + " = ?";
            args.add(transaction);
        }
        return db.update(marked(db, "insert into " + table +
                " (data_source, entity_type, property_name, keys_json, reason)", suffix), args);
    }

    CompletionStage<ReactiveResultSet> claim(ReactiveConnection db) {
        boolean oracle = product == DatabaseProduct.ORACLE;
        boolean sqlServer = product == DatabaseProduct.SQL_SERVER;
        String tx = oracle ? "dbms_transaction.local_transaction_id(true)" : transactionId();
        String projection = "select id, entity_type, property_name, keys_json, reason, " + tx + " from " + table;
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

    CompletionStage<Integer> acknowledge(ReactiveConnection db, List<?> ids, String transaction) {
        if (!db.isTransactionActive())
            return CompletableFuture.completedFuture(0);
        var args = new ArrayList<Object>();
        args.add(source);
        args.addAll(ids);
        args.add(transaction);
        // Compare inside the DELETE. A check made before an asynchronous callback cannot protect a reused connection.
        String sql = marked(db, "delete from " + table, " where data_source = ? and id in (" +
                String.join(", ", Collections.nCopies(ids.size(), "?")) + ") and " + transactionId() + " = ?");
        return db.update(sql, args);
    }

    static String marked(ReactiveConnection connection, String prefix, String suffix) {
        var positions = new ArrayList<Integer>();
        for (int i = 0; i < suffix.length(); i++) {
            if (suffix.charAt(i) == '?')
                positions.add(prefix.length() + i + 1);
        }
        return connection.renderSql(prefix + suffix, positions, positions.size());
    }
}
