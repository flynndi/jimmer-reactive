package io.github.flynndi.jimmer.reactive.vertx;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;

import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.vertx.oracleclient.OracleClient;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.desc.ColumnDescriptor;
import io.vertx.sqlclient.impl.PropertyKindMap;
import io.vertx.sqlclient.impl.RowBase;
import io.vertx.sqlclient.impl.RowSetImpl;
import io.vertx.sqlclient.internal.RowDescriptorBase;

@Tag("oracle")
class OracleGeneratedKeysTest {

    @Test
    void rejectsMissingWrongOrAmbiguousColumnsAndLeavesNumberConversionToJimmer() {
        var result = new InsertResult();
        assertThrows(ExecutionException.class, () -> OracleGeneratedKeys.read(result, "ItemId"));
        var key = new BigDecimal("9007199254740993");
        result.key("ITEMID", key);
        assertThrows(ExecutionException.class, () -> OracleGeneratedKeys.read(result, "ItemId"));
        result.key("ItemId", new byte[] { 1 });
        assertThrows(ExecutionException.class, () -> OracleGeneratedKeys.read(result, "ItemId"));
        result.key("ItemId", null);
        assertThrows(ExecutionException.class, () -> OracleGeneratedKeys.read(result, "ItemId"));
        var row = result.key("ItemId", key);
        assertSame(key, OracleGeneratedKeys.read(result, "ItemId"));
        row.addValue(2L);
        assertThrows(ExecutionException.class, () -> OracleGeneratedKeys.read(result, "ItemId"));
    }

    private static class InsertResult extends RowSetImpl<Row> {
        Row key(String column, Object value) {
            var key = new RowBase(new RowDescriptorBase(new ColumnDescriptor[0])) {
                @Override
                public String getColumnName(int index) {
                    return column;
                }
            };
            key.addValue(value);
            properties = new PropertyKindMap().put(OracleClient.GENERATED_KEYS, key);
            return key;
        }

        @Override
        public int rowCount() {
            return 1;
        }

        @Override
        public int size() {
            return -1;
        }
    }
}
