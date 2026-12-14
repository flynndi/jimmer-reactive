package io.github.flynndi.jimmer.reactive.vertx;

import static org.junit.jupiter.api.Assertions.*;

import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.vertx.mysqlclient.MySQLClient;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.impl.PropertyKindMap;
import io.vertx.sqlclient.impl.RowSetImpl;

@Tag("mysql")
class MySqlGeneratedKeysTest {

    @Test
    void requiresTheTypedPropertyOfOneInsert() {
        var rows = new InsertResult();
        assertThrows(ExecutionException.class, () -> MySqlGeneratedKeys.read(rows, "ID"));
        rows.key("41");
        var failure = assertThrows(ExecutionException.class, () -> MySqlGeneratedKeys.read(rows, "ID"));
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        rows.key(0L);
        assertThrows(ExecutionException.class, () -> MySqlGeneratedKeys.read(rows, "ID"));
        rows.key(41L);
        assertEquals(41L, MySqlGeneratedKeys.read(rows, "ID"));
        rows.count = 2;
        assertThrows(ExecutionException.class, () -> MySqlGeneratedKeys.read(rows, "ID"));
        rows.count = 1;
        rows.size = 1;
        assertThrows(ExecutionException.class, () -> MySqlGeneratedKeys.read(rows, "ID"));
        rows.size = 0;
        rows.next = new InsertResult();
        assertThrows(ExecutionException.class, () -> MySqlGeneratedKeys.read(rows, "ID"));
    }

    @Test
    void batchNeedsOneResultPerInputEvenForEmptyRows() {
        var rows = new InsertResult();
        assertThrows(ExecutionException.class, () -> VertxReactiveConnection.batchRows(rows, 2));
        rows.next = new InsertResult();
        assertThrows(ExecutionException.class, () -> VertxReactiveConnection.batchRows(rows, 1));
        assertEquals(2, VertxReactiveConnection.batchRows(rows, 2).size());
    }

    // Use Vert.x's own typed property check, including its exception for a wrong value type.
    private static class InsertResult extends RowSetImpl<Row> {
        int count = 1;
        int size;
        InsertResult next;

        void key(Object value) {
            properties = new PropertyKindMap().put(MySQLClient.LAST_INSERTED_ID, value);
        }

        @Override
        public int rowCount() {
            return count;
        }

        @Override
        public int size() {
            return size;
        }

        @Override
        public InsertResult next() {
            return next;
        }
    }
}
