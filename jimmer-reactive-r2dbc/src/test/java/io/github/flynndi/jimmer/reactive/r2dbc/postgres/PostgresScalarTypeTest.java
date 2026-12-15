package io.github.flynndi.jimmer.reactive.r2dbc.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.*;
import java.util.List;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.model.time.TimeRow;
import org.babyfish.jimmer.sql.model.time.TimeRowDraft;
import org.babyfish.jimmer.sql.model.time.TimeRowTable;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.r2dbc.model.issue1084.DocumentStorage;
import io.github.flynndi.jimmer.reactive.r2dbc.model.issue1084.DocumentStorageTable;

class PostgresScalarTypeTest extends PostgresTestSupport {

    private ReactiveJSqlClient.Builder libraryClientBuilder() {
        return clientBuilder(Book.class, BookStore.class, Author.class, Country.class);
    }

    @Test
    void readsByteaThroughTheEntityPropertyReader() throws Exception {
        await(db.update("create temporary table document_storage(id bigint, file_content bytea)", List.of()));
        await(db.update("insert into pg_temp.document_storage values (1, decode('0080ff', 'hex'))", List.of()));
        var table = DocumentStorageTable.$;
        var bytes = await(clientBuilder(DocumentStorage.class).build()
                .createQuery(table).where(table.fileContent().in(List.of(new byte[] { 0, -128, -1 }, new byte[] { 1 })))
                .select(table.fileContent()).fetchOne());
        assertArrayEquals(new byte[] { 0, -128, -1 }, bytes);
    }

    @Test
    void preservesDigitsBeyondLongAndDoublePrecision() throws Exception {
        await(db.update("create temporary table book(price numeric)", List.of()));
        await(db.update("insert into pg_temp.book values (98765432109876543210.123456789)", List.of()));
        var price = new BigDecimal("98765432109876543210.123456789");
        var book = BookTable.$;
        var whole = Expression.any().sql(BigInteger.class, "trunc(%e)", book.price());
        var row = await(libraryClientBuilder().build().createQuery(book).where(book.price().eq(price))
                .select(book.price(), whole).fetchOne());
        assertEquals(price, row.get_1());
        assertEquals(price.toBigInteger(), row.get_2());
    }

    @Test
    void appliesEnumMappingAndPropertyProviderToPredicatesAndProjections() throws Exception {
        await(db.update("create temporary table author(first_name text, last_name text, gender text)", List.of()));
        await(db.update("insert into pg_temp.author values ('db/Ada', 'Lovelace', 'F')", List.of()));
        var client = libraryClientBuilder().setScalarProvider(AuthorProps.FIRST_NAME, new ScalarProvider<String, String>() {
            @Override
            public String toSql(String value) {
                return "db/" + value;
            }

            @Override
            public String toScalar(String value) {
                return value.substring(3);
            }
        }).build();
        var author = AuthorTable.$;
        var row = await(client.createQuery(author)
                .where(author.firstName().eq("Ada"), author.gender().eq(Gender.FEMALE))
                .select(author.firstName(), author.lastName(), author.gender()).fetchOne());
        assertEquals("Ada", row.get_1());
        assertEquals("Lovelace", row.get_2());
        assertEquals(Gender.FEMALE, row.get_3());
    }

    @Test
    void readsSmallAndFloatingPointNumbersAndNulls() throws Exception {
        await(db.update("create temporary table time_row(id bigint)", List.of()));
        await(db.update("insert into pg_temp.time_row values (1)", List.of()));
        var row = await(clientBuilder(TimeRow.class).build().createQuery(TimeRowTable.$).select(
                Expression.any().sql(Byte.class, "-120::smallint"),
                Expression.any().sql(Short.class, "1234::smallint"),
                Expression.any().sql(Float.class, "1.125::real"),
                Expression.any().sql(Double.class, "0.25::float8"),
                Expression.any().sql(Double.class, "null::float8")).fetchOne());
        assertEquals((byte) -120, row.get_1());
        assertEquals((short) 1234, row.get_2());
        assertEquals(1.125F, row.get_3());
        assertEquals(0.25D, row.get_4());
        assertNull(row.get_5());
    }

    @Test
    void mapsLegacyTimePropertiesThroughNativeParameters() throws Exception {
        await(db.update(
                """
                        create temporary table time_row(id bigint primary key, value1 timestamp, value2 date, value3 time, value4 timestamp)
                        """,
                List.of()));
        var date = java.sql.Date.valueOf("2025-02-03");
        var time = java.sql.Time.valueOf("10:20:30");
        var timestamp = java.sql.Timestamp.valueOf("2025-02-03 10:20:30.123456");
        var instant = new java.util.Date(timestamp.getTime());
        var zone = ZoneOffset.ofHours(-4);
        var client = clientBuilder(TimeRow.class).setZoneId(zone).build();
        var input = TimeRowDraft.$.produce(d -> d.setId(1L).setValue1(instant).setValue2(date)
                .setValue3(time).setValue4(timestamp));
        await(client.saveCommand(input).setMode(SaveMode.INSERT_ONLY).execute());
        var t = TimeRowTable.$;
        var row = await(client.createQuery(t).where(t.value4().eq(timestamp))
                .select(t.value1(), t.value2(), t.value3(), t.value4()).fetchOne());
        assertEquals(instant, row.get_1());
        assertEquals(date, row.get_2());
        assertEquals(time, row.get_3());
        assertEquals(timestamp, row.get_4());
        var raw = await(db.select("select value4 from pg_temp.time_row", List.of())).rows().getFirst();
        assertEquals(LocalDateTime.ofInstant(timestamp.toInstant(), zone), raw.get(0));
    }

    @Test
    void keepsWallTimeAndInstantsDistinctAcrossSessionAndClientZones() throws Exception {
        await(db.update("set time zone 'America/New_York'", List.of()));
        await(db.update("""
                create temporary table time_row(
                    value5 date, value6 time(6), value7 timestamp(6), value8 timestamptz(6), value9 timestamptz(6)
                )
                """, List.of()));
        var zone = ZoneId.of("Asia/Shanghai");
        // This wall time falls in Shanghai's spring-forward gap.
        var local = LocalDateTime.parse("1991-04-14T02:15:37.123456");
        var offset = OffsetDateTime.parse("2024-03-10T01:59:59.987654-05:00");
        await(db.update("insert into pg_temp.time_row values ($1, $2, $3, $4, $4)",
                List.of(local.toLocalDate(), local.toLocalTime(), local, offset)));
        var t = TimeRowTable.$;
        var instant = Expression.any().sql(Instant.class, "cast(%e as timestamptz)", t.value8());
        var row = await(clientBuilder(TimeRow.class).setZoneId(zone).build().createQuery(t)
                .where(t.value5().eq(local.toLocalDate()), t.value6().eq(local.toLocalTime()),
                        t.value7().eq(local), t.value8().eq(offset))
                .select(t.value5(), t.value6(), t.value7(), t.value8(), t.value9(), instant).fetchOne());
        assertEquals(local.toLocalDate(), row.get_1());
        assertEquals(local.toLocalTime(), row.get_2());
        assertEquals(local, row.get_3());
        assertEquals(offset.atZoneSameInstant(zone).toOffsetDateTime(), row.get_4());
        assertEquals(offset.atZoneSameInstant(zone), row.get_5());
        assertEquals(offset.toInstant(), row.get_6());
    }
}
