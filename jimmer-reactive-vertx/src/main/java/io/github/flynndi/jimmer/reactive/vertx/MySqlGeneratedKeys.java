package io.github.flynndi.jimmer.reactive.vertx;

import org.babyfish.jimmer.jackson.ClassUtils;
import org.babyfish.jimmer.sql.exception.ExecutionException;

import io.vertx.mysqlclient.MySQLClient;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;

/** Only the MySQL driver supplies LAST_INSERTED_ID. Never infer an ID from an update count. */
final class MySqlGeneratedKeys {

    static final boolean AVAILABLE = ClassUtils.classExists("io.vertx.mysqlclient.MySQLClient");

    static Object read(RowSet<Row> rows, String column) {
        String message = "INSERT must return exactly one generated key for " + column;
        if (rows.rowCount() != 1 || rows.size() != 0 || rows.next() != null)
            throw new ExecutionException(message);
        Object key;
        try {
            key = rows.property(MySQLClient.LAST_INSERTED_ID);
        } catch (IllegalArgumentException ex) {
            throw new ExecutionException(message, ex);
        }
        if (!(key instanceof Long id) || id <= 0)
            throw new ExecutionException(message);
        return id;
    }
}
