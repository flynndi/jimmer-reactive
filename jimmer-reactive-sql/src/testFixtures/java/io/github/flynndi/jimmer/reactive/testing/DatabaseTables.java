package io.github.flynndi.jimmer.reactive.testing;

import java.util.UUID;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.runtime.DefaultDatabaseNamingStrategy;

import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;

/** Use real, per-test tables so a commit, rollback or reconnect cannot hide the result. */
final class DatabaseTables extends DefaultDatabaseNamingStrategy {

    final String items = "JR_ITEM_" + UUID.randomUUID().toString().substring(0, 8);
    final String links = items + "_LINK";
    final DatabaseProduct product;

    DatabaseTables(DatabaseProduct product) {
        super(false);
        this.product = product;
    }

    @Override
    public String tableName(ImmutableType type) {
        return items;
    }

    @Override
    public String middleTableName(ImmutableProp prop) {
        return links;
    }

    String createItems() {
        String text = switch (product) {
            case ORACLE -> "varchar2(64)";
            case SQL_SERVER -> "nvarchar(64)";
            default -> "varchar(64)";
        };
        String flag = switch (product) {
            case ORACLE -> "number(1)";
            case SQL_SERVER -> "bit";
            default -> "boolean";
        };
        String time = switch (product) {
            case MYSQL, MARIADB -> "datetime(6)";
            case SQL_SERVER -> "datetime2(6)";
            default -> "timestamp(6)";
        };
        String binary = switch (product) {
            case POSTGRESQL -> "bytea";
            case ORACLE -> "raw(32)";
            default -> "varbinary(32)";
        };
        return "create table " + items + "(ID " + number() + " primary key, CODE " + text +
                " not null unique, ENABLED " + flag + ", QUANTITY " + number() + ", AMOUNT decimal(24,6), " +
                "CHANGED_AT " + time + ", PAYLOAD " + binary + ", PARENT_ID " + number() + ")";
    }

    String createLinks() {
        return "create table " + links + "(SOURCE_ID " + number() + " not null, TARGET_ID " + number() +
                " not null, primary key (SOURCE_ID, TARGET_ID))";
    }

    String drop(String table) {
        return "drop table " + table + (product == DatabaseProduct.ORACLE ? " purge" : "");
    }

    private String number() {
        return product == DatabaseProduct.ORACLE ? "number(19)" : "bigint";
    }
}
