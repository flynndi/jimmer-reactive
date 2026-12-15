package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.StreamSupport;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItem;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItemProps;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItemTable;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookProps;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookTable;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreTable;

class PostgresDirectUpdateTest extends PostgresSaveSupport {

    @Test
    void updatesOnlyMatchingRowsAndUsesOldValuesInAssignments() throws Exception {
        await(observer.query("create table stock_item(id bigint primary key, sku text not null, description text)").execute());
        await(observer.query("insert into stock_item values (101,'a','keep'),(102,'b','keep'),(103,'protected','keep')")
                .execute());
        var client = clientBuilder(false, StockItem.class).addFilters(new Filter<StockItemProps>() {
            @Override
            public void filter(FilterArgs<StockItemProps> args) {
                args.where(args.getTable().sku().ne("protected"));
            }
        }).build();
        var item = StockItemTable.$;
        var update = client.createUpdate(item);
        assertSame(item, update.getTable());
        assertEquals(2, await(update.set(item.description(), item.sku().concat(".test"))
                .set(item.sku(), "updated").where(Predicate.or(item.id().eq(103L), item.id().lt(103L))).execute()));
        assertEquals(List.of("updated:a.test", "updated:b.test", "protected:keep"), items());
        assertEquals(0, await(client.createUpdate(item).set(item.sku(), "ignored")
                .where(item.id().eq(404L)).execute()));
        assertEquals(2, await(client.createUpdate(item).set(item.description(), (String) null).execute()));
        assertEquals(List.of("updated:null", "updated:null", "protected:keep"), items());
    }

    @Test
    void updatesAndFiltersByAReferenceIdInTheRootTable() throws Exception {
        await(observer.query("insert into store(name) values ('first'), ('second')").execute());
        await(observer.query("insert into store_book(name, store_id) values ('one', 101), ('two', 102)").execute());
        var book = StoreBookTable.$;
        var client = client(false);
        assertEquals(1, await(client.createUpdate(book).set(book.storeId(), 102L)
                .where(book.storeId().eq(101L)).execute()));
        assertEquals(2, await(client.createUpdate(book).set(book.store().id(), 101L)
                .where(book.store().id().eq(102L)).execute()));
        var row = await(observer.query("select count(*) from store_book where store_id = 101").execute()).iterator().next();
        assertEquals(2L, row.getLong(0));
        assertEquals(2, await(client.createUpdate(StoreTable.$).set(StoreTable.$.name(), "all").execute()));
    }

    @Test
    void reevaluatesTheCurrentFilterOnEachExecutionOfOneCommand() throws Exception {
        await(observer.query("insert into store(name) values ('first'), ('second')").execute());
        await(observer.query("insert into store_book(name, store_id) values ('one', 101), ('two', 102)").execute());
        var visibleStore = new AtomicLong(101L);
        var client = clientBuilder(false).addFilters(new Filter<StoreBookProps>() {
            @Override
            public void filter(FilterArgs<StoreBookProps> args) {
                args.where(args.getTable().storeId().eq(visibleStore.get()));
            }
        }).build();
        var book = StoreBookTable.$;
        var command = client.createUpdate(book).set(book.name(), book.name().concat("!"));
        assertEquals(1, await(command.execute()));
        visibleStore.set(102L);
        assertEquals(1, await(command.execute()));
        var rows = await(observer.query("select name from store_book order by id").execute());
        assertEquals(List.of("one!", "two!"), StreamSupport.stream(rows.spliterator(), false)
                .map(row -> row.getString(0)).toList());
    }

    @Test
    void validatesAssignmentsAndTransactionRequirements() throws Exception {
        var client = client(true);
        var book = StoreBookTable.$;
        assertEquals(0, await(client.createUpdate(book).execute()));
        assertThrows(IllegalStateException.class, () -> client.createUpdate(book)
                .set(book.name(), "one").set(book.name(), "two"));
        assertThrows(IllegalArgumentException.class, () -> client.createUpdate(book)
                .set(book.store().name(), "outside"));
        var joined = client.createUpdate(book).set(book.name(), book.store().name());
        assertInstanceOf(UnsupportedOperationException.class,
                assertThrows(ExecutionException.class, () -> await(joined.execute())).getCause());
        var value = Expression.any().value("shared");
        var store = StoreTable.$;
        var command = client.createUpdate(store);
        command.set(store.name(), value);
        assertThrows(IllegalStateException.class, () -> command.set(store.website(), value));
        command.set(store.website(), "still assignable");
        var guarded = client.createUpdate(book).set(book.name(), "new");
        assertInstanceOf(IllegalStateException.class,
                assertThrows(ExecutionException.class, () -> await(guarded.execute())).getCause());
    }

    private List<String> items() throws Exception {
        var rows = await(observer.query("select sku, description from stock_item order by id").execute());
        return StreamSupport.stream(rows.spliterator(), false)
                .map(row -> row.getString(0) + ":" + row.getString(1)).toList();
    }
}
