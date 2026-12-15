package io.github.flynndi.jimmer.reactive.vertx;

import java.util.List;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.Tuple;

// Keep access to package-private driver operations in test code.
public abstract class VertxDriverTestSupport {

    protected static Object mySqlKey(RowSet<Row> rows, String column) {
        return MySqlGeneratedKeys.read(rows, column);
    }

    protected static Object oracleKey(RowSet<Row> rows, String column) {
        return OracleGeneratedKeys.read(rows, column);
    }

    protected static List<ReactiveResultSet> batchRows(RowSet<Row> rows, int expected) {
        return VertxReactiveConnection.batchRows(rows, expected);
    }

    protected static Tuple tuple(VertxReactiveConnection connection, List<Object> values) {
        return connection.tuple(values);
    }
}
