package io.github.flynndi.jimmer.reactive.runtime;

import static io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.dialect.MariaDbDialect;
import org.babyfish.jimmer.sql.dialect.MySql5Dialect;
import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;

class CatalogQueryTest implements ReactiveConnection {

    private List<Object> bindings;

    @Test
    void bindsQualifiedNamesWithoutFoldingQuotedParts() {
        CatalogQuery.read(this, ORACLE, "orders.\"Book.v2\"");
        assertEquals(List.of("Book.v2", "ORDERS"), bindings);
        CatalogQuery.read(this, H2, "\"Orders.v2\".\"Book\"\"Title\"");
        assertEquals(List.of("Book\"Title", "Orders.v2"), bindings);
        CatalogQuery.read(this, MYSQL, "`Shop`.`Titles``2`");
        assertEquals(List.of("Titles`2", "Shop"), bindings);
        CatalogQuery.read(this, SQL_SERVER, "[Sales].[A.B]");
        assertEquals(List.of("[Sales].[A.B]"), bindings);
        assertThrows(IllegalArgumentException.class, () -> CatalogQuery.read(this, SQL_SERVER, "db.dbo.BOOK"));
        assertThrows(IllegalArgumentException.class, () -> CatalogQuery.read(this, ORACLE, "\"unclosed"));
    }

    @Test
    void distinguishesTheSharedMySqlDriverAndAcceptsCustomDialects() {
        assertFalse(MYSQL.matches(new MariaDbDialect()));
        assertFalse(MARIADB.matches(new MySqlDialect()));
        assertTrue(MYSQL.matches(new MySql5Dialect()));
        assertTrue(MYSQL.matches(new MySqlDialect() {
        }));
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
        for (var binding : args)
            assertFalse(sql.contains((String) binding), sql);
        bindings = args;
        return CompletableFuture.completedFuture(new ReactiveResultSet(List.of()));
    }

    @Override
    public boolean isTransactionActive() {
        return false;
    }
}
