package io.github.flynndi.jimmer.reactive.r2dbc.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.collection.TypedList;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.model.embedded.*;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.r2dbc.model.pg.PgArrayModel;
import io.github.flynndi.jimmer.reactive.r2dbc.model.pg.PgArrayModelDraft;
import io.github.flynndi.jimmer.reactive.r2dbc.model.pg.PgArrayModelFetcher;

class PostgresArrayTest extends PostgresTestSupport {

    @Test
    void roundTripsPrimitiveEmptyAndNullableElements() throws Exception {
        await(db.update("""
                create temporary table pg_array_model(
                    id bigint primary key, int_arr int[], integer_arr int[], text_arr text[], text_list text[]
                )
                """, List.of()));
        var client = clientBuilder(PgArrayModel.class).build();
        var input = PgArrayModelDraft.$.produce(d -> d.setId(1L).setIntArr(new int[] { 1, 2 })
                .setIntegerArr(new Integer[] { 3, null }).setTextArr(new String[0]).setTextList(List.of("?,", "中文")));
        await(client.saveCommand(input).setMode(SaveMode.INSERT_ONLY).execute());
        var fetch = PgArrayModelFetcher.$.intArr().integerArr().textArr().textList();
        var loaded = await(client.findById(fetch, 1L));
        assertArrayEquals(input.intArr(), loaded.intArr());
        assertArrayEquals(input.integerArr(), loaded.integerArr());
        assertArrayEquals(input.textArr(), loaded.textArr());
        assertEquals(input.textList(), loaded.textList());
    }

    @Test
    void retainsComponentTypesWhenValuesAreMissing() throws Exception {
        var instant = Instant.parse("2026-01-01T00:00:00Z");
        var row = await(db.select("select ($1)[1], ($1)[2], cardinality($2), ($3)[1]", List.of(
                new TypedList<>("timestamptz", new Instant[] { instant, null }),
                new TypedList<>("timestamptz", new Instant[0]),
                new TypedList<>("uuid", new UUID[] { null })))).rows().getFirst();
        assertEquals(instant, ((OffsetDateTime) row.get(0)).toInstant());
        assertNull(row.get(1));
        assertEquals(0, row.get(2));
        assertNull(row.get(3));
    }

    @Test
    void usesAnyForRootPredicatesAndOneQueryForAllReferences() throws Exception {
        var sql = new ArrayList<String>();
        var client = clientBuilder(Book.class, BookStore.class, Author.class, Country.class)
                .setExecutor(recording(sql)).build();
        await(db.update("create temporary table book(id uuid primary key, store_id uuid)", List.of()));
        await(db.update("create temporary table book_store(id uuid primary key, name text)", List.of()));
        var a = UUID.randomUUID();
        var b = UUID.randomUUID();
        await(db.update("insert into pg_temp.book values ($1, $2), ($2, $1)", List.of(a, b)));
        await(db.update("insert into pg_temp.book_store values ($1, 'A'), ($2, 'B')", List.of(a, b)));
        var t = BookTable.$;
        var books = await(client.createQuery(t).where(t.id().in(List.of(a, b)))
                .select(t.fetch(BookFetcher.$.store(BookStoreFetcher.$.name()))).execute());
        assertEquals(2, books.size());
        for (var book : books) {
            assertEquals(book.id().equals(a) ? "B" : "A", book.store().name());
        }
        assertEquals(2, sql.size());
        assertTrue(sql.getFirst().contains("= any($1)"), sql::toString);
        assertTrue(sql.getLast().contains(" in ($1, $2)"), sql::toString);
    }

    @Test
    void keepsCompositeKeysAsTuples() throws Exception {
        var sql = new ArrayList<String>();
        var client = clientBuilder(Order.class, OrderItem.class, Product.class).setExecutor(recording(sql)).build();
        await(db.update("create temporary table order_(order_x text, order_y text, name text)", List.of()));
        await(db.update("insert into pg_temp.order_ values ('a','1','A'), ('b','2','B'), ('a','2','C')", List.of()));
        var ids = List.of(OrderIdDraft.$.produce(d -> d.setX("a").setY("1")),
                OrderIdDraft.$.produce(d -> d.setX("b").setY("2")));
        var t = OrderTable.$;
        assertEquals(List.of("A", "B"), await(client.createQuery(t).where(t.id().in(ids))
                .orderBy(t.name()).select(t.name()).execute()));
        assertTrue(sql.getFirst().contains(" in (($1, $2), ($3, $4))"), sql::toString);
    }

    private ReactiveExecutor recording(List<String> statements) {
        return new R2dbcReactiveExecutor((c, sql, args) -> {
            statements.add(sql);
            return ReactiveExecutor.DEFAULT.select(c, sql, args);
        });
    }
}
