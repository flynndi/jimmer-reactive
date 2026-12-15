package io.github.flynndi.jimmer.reactive.r2dbc.sqlserver;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import org.babyfish.jimmer.sql.dialect.SqlServerDialect;
import org.babyfish.jimmer.sql.model.embedded.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcTestSupport;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import reactor.core.publisher.Mono;

class SqlServerQueryTest extends R2dbcTestSupport {

    private final List<String> sql = new ArrayList<>();
    private final OrderTable table = OrderTable.$;
    private ReactiveJSqlClient client;

    SqlServerQueryTest() {
        super(NativeDatabases.SQL_SERVER, new SqlServerDialect());
    }

    @BeforeEach
    void createOrders() throws Exception {
        await(Mono.from(connection.beginTransaction()).toFuture());
        await(db.update("create table ORDER_(ORDER_X varchar(8), ORDER_Y varchar(8), NAME varchar(16), " +
                "primary key (ORDER_X, ORDER_Y))", List.of()));
        await(db.update("insert into ORDER_ values ('a','1','A'), ('a','2','B'), ('b','2','C')", List.of()));
        client = recordingClient(sql::add, Order.class, OrderItem.class, Product.class);
    }

    @AfterEach
    void rollback() throws Exception {
        if (db != null && db.isTransactionActive())
            await(Mono.from(connection.rollbackTransaction()).toFuture());
    }

    @Test
    void locksAndPagesMatchingCompositeKeys() throws Exception {
        var ids = List.of(OrderIdDraft.$.produce(d -> d.setX("a").setY("1")),
                OrderIdDraft.$.produce(d -> d.setX("b").setY("2")));
        var query = client.createQuery(table).where(table.id().in(ids)).orderBy(table.name()).select(table.name());
        assertEquals(List.of("C"), await(query.forUpdate().limit(1, 1).execute()));
        assertTrue(sql.getFirst().contains("with(updlock, rowlock) where "), sql::toString);
        assertTrue(await(query.exists()));
        assertEquals(1, await(client.createQuery(table).select(table.name()).limit(1).execute()).size());
        assertEquals(List.of("A"), await(client.createQuery(table).select(table.name()).distinct().limit(1).execute()));
    }

    @Test
    void splitsAThousandAndOneValuesWithoutDroppingEitherEnd() throws Exception {
        var names = IntStream.rangeClosed(0, 1000).mapToObj(i -> i == 0 ? "A" : i == 1000 ? "C" : "X" + i).toList();
        assertEquals(List.of("A", "C"), await(client.createQuery(table).where(table.name().in(names))
                .orderBy(table.name()).select(table.name()).execute()));
        assertTrue(sql.getFirst().contains("@P999) or tb_1_.NAME in (@P1000)"), sql::toString);
    }
}
