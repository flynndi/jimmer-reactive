package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.model.time.TimeRow;
import org.babyfish.jimmer.sql.model.time.TimeRowTable;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.UuidNode;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.UuidNodeFetcher;
import io.vertx.sqlclient.Tuple;

class PostgresScalarTypeTest extends PostgresTestSupport {

    private final List<String> statements = new ArrayList<>();

    private ReactiveJSqlClient client(Class<?> type) {
        return client(type, null);
    }

    private ReactiveJSqlClient client(Class<?> type, ZoneId zoneId) {
        return ReactiveJSqlClient.newBuilder()
                .setZoneId(zoneId)
                .setEntityManager(new EntityManager(type))
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setExecutor((connection, sql, bindings) -> {
                    statements.add(sql);
                    return ReactiveExecutor.DEFAULT.select(connection, sql, bindings);
                }).build();
    }

    @Test
    void castsTypedNullWhenPostgresCannotInferItsType() throws Exception {
        await(pool.query("create temporary table time_row(id bigint)").execute());
        await(pool.query("insert into pg_temp.time_row values (1)").execute());
        var table = TimeRowTable.$;
        var type = Expression.string().sql("pg_typeof(%v)::text",
                ctx -> ctx.value(new DbLiteral.DbNull(UUID.class)));
        var arrayType = Expression.string().sql("pg_typeof(%v)::text",
                ctx -> ctx.value(new DbLiteral.DbNull(UUID[].class)));
        var empty = Expression.string().sql("coalesce(%v, %v)",
                ctx -> ctx.value(new DbLiteral.DbNull(String.class)).value(""));
        var row = await(client(TimeRow.class).createQuery(table)
                .where(table.id().eq(1L)).select(type, empty, arrayType).fetchOne());
        assertEquals("uuid", row.get_1());
        assertEquals("", row.get_2());
        assertEquals("uuid[]", row.get_3());
        assertTrue(statements.getFirst().contains("pg_typeof($1::uuid)::text"), statements::toString);
        assertTrue(statements.getFirst().contains("coalesce($2::text, $3)"), statements::toString);
        assertTrue(statements.getFirst().contains("pg_typeof($4::uuid[])::text"), statements::toString);
        assertTrue(statements.getFirst().contains(".ID = $5"), statements::toString);
    }

    @Test
    void looksUpNativeUuidAndLoadsANullableForeignKey() throws Exception {
        var parent = UUID.fromString("10000000-0000-0000-0000-000000000001");
        var child = UUID.fromString("10000000-0000-0000-0000-000000000002");
        await(pool.query("create temporary table uuid_node(id uuid primary key, parent_id uuid references uuid_node)")
                .execute());
        var rows = await(pool.preparedQuery("insert into pg_temp.uuid_node values ($1, null), ($2, $1) returning id, parent_id")
                .execute(Tuple.of(parent, child)));
        var fetcher = UuidNodeFetcher.$.parentId();
        var client = client(UuidNode.class);
        for (var row : rows) {
            var node = await(client.findById(fetcher, row.getUUID(0)));
            assertEquals(row.getUUID(0), node.id());
            assertEquals(row.getUUID(1), node.parentId());
        }
    }

    @Test
    void keepsWallTimeAndTimestampWithTimeZoneDistinctToMicroseconds() throws Exception {
        await(pool.query("set time zone 'America/New_York'").execute());
        await(pool.query("create temporary table time_row(id bigint, value7 timestamp(6), value8 timestamptz(6))").execute());
        // This wall time falls inside the 1991 spring-forward gap in Asia/Shanghai.
        var local = LocalDateTime.parse("1991-04-14T02:15:37.123456");
        var offset = OffsetDateTime.parse("2024-03-10T01:59:59.987654-05:00");
        await(pool.preparedQuery("insert into pg_temp.time_row values (1, $1, $2)")
                .execute(Tuple.of(local, offset)));
        var table = TimeRowTable.$;
        var instant = Expression.any().sql(Instant.class, "cast(%e as timestamptz)",
                Expression.value(offset.toInstant()));
        for (var zone : java.util.Arrays.asList(null, ZoneId.of("America/Los_Angeles"))) {
            var row = await(client(TimeRow.class, zone).createQuery(table)
                    .where(table.value7().eq(local), table.value8().eq(offset))
                    .select(table.value7(), table.value8(), instant).fetchOne());
            assertEquals(local, row.get_1());
            assertEquals(offset.atZoneSameInstant(zone != null ? zone : ZoneId.systemDefault()).toOffsetDateTime(),
                    row.get_2());
            assertEquals(offset.toInstant(), row.get_3());
        }
    }
}
