package io.github.flynndi.jimmer.reactive.testing;

import java.util.UUID;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.runtime.DefaultDatabaseNamingStrategy;

import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;

/** The Spring and Quarkus consumers use the same KSP Book model and own only this table. */
public final class KotlinBookTable extends DefaultDatabaseNamingStrategy {

    private final DatabaseProduct database;
    private final Class<?> bookType;
    private final String table = "JR_K_" + UUID.randomUUID().toString().substring(0, 8);

    public KotlinBookTable(DatabaseProduct database, Class<?> bookType) {
        super(false);
        this.database = database;
        this.bookType = bookType;
    }

    @Override
    public String tableName(ImmutableType type) {
        return type.getJavaClass() == bookType ? table : super.tableName(type);
    }

    public String createSql() {
        String number = database == DatabaseProduct.ORACLE ? "number(19)" : "bigint";
        String identity = switch (database) {
            case MYSQL, MARIADB -> "auto_increment";
            case SQL_SERVER -> "identity(1,1)";
            default -> "generated always as identity";
        };
        return "create table " + table + " (ID " + number + " " + identity + " primary key, " +
                "NAME varchar(32) not null unique, SUBTITLE varchar(32) default 'KSP', STORE_ID " + number + ")";
    }

    public String selectSql() {
        return "select ID from " + table;
    }

    public String dropSql() {
        return "drop table " + table + (database == DatabaseProduct.ORACLE ? " purge" : "");
    }
}
