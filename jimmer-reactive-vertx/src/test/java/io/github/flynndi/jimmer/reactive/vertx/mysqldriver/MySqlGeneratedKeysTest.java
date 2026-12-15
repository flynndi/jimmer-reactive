package io.github.flynndi.jimmer.reactive.vertx.mysqldriver;

import static org.junit.jupiter.api.Assertions.*;

import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.VertxDriverTestSupport;
import io.vertx.mysqlclient.MySQLClient;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.impl.PropertyKindMap;
import io.vertx.sqlclient.impl.RowSetImpl;

class MySqlGeneratedKeysTest extends VertxDriverTestSupport {

    @Test
    void requiresTheTypedPropertyOfOneInsert() {
        var rows = new InsertResult();
        assertThrows(ExecutionException.class, () -> mySqlKey(rows, "ID"));
        rows.key("41");
        var failure = assertThrows(ExecutionException.class, () -> mySqlKey(rows, "ID"));
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        rows.key(0L);
        assertThrows(ExecutionException.class, () -> mySqlKey(rows, "ID"));
        rows.key(41L);
        assertEquals(41L, mySqlKey(rows, "ID"));
        rows.count = 2;
        assertThrows(ExecutionException.class, () -> mySqlKey(rows, "ID"));
        rows.count = 1;
        rows.size = 1;
        assertThrows(ExecutionException.class, () -> mySqlKey(rows, "ID"));
        rows.size = 0;
        rows.next = new InsertResult();
        assertThrows(ExecutionException.class, () -> mySqlKey(rows, "ID"));
    }

    @Test
    void batchNeedsOneResultPerInputEvenForEmptyRows() {
        var rows = new InsertResult();
        assertThrows(ExecutionException.class, () -> batchRows(rows, 2));
        rows.next = new InsertResult();
        assertThrows(ExecutionException.class, () -> batchRows(rows, 1));
        assertEquals(2, batchRows(rows, 2).size());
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
