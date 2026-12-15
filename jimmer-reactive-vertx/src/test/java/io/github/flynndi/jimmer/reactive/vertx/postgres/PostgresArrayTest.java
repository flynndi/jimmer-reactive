package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import org.babyfish.jimmer.sql.collection.TypedList;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.*;

class PostgresArrayTest extends PostgresTestSupport {

    @Test
    void roundTripsSqlNullEmptyAndPopulatedTextArrays() throws Exception {
        await(pool.query("create temporary table pg_value(id bigint generated always as identity, tags text[])").execute());
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(PgValue.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool)).build();
        for (String[] tags : Arrays.asList(null, new String[0], new String[] { "alpha", null, "b,?长" })) {
            var entity = PgValueDraft.$.produce(d -> d.setTags(tags));
            var saved = await(client.save(entity, INSERT_ONLY, APPEND)).getModifiedEntity();
            var loaded = await(client.findById(PgValueFetcher.$.tags(), saved.id()));
            assertArrayEquals(tags, loaded.tags());
        }
    }

    @Test
    void transactionTriggerComparesIndependentArraySnapshotsByContents() throws Exception {
        await(pool.query("create temporary table pg_value(id bigint primary key, tags text[], document jsonb)").execute());
        await(pool.query("insert into pg_value values (1, array['old',null], null)").execute());
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(PgValue.class))
                .setDialect(new VertxPostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool)).build();
        var events = new ArrayList<EntityEvent<PgValue>>();
        client.getTriggers().addEntityListener(PgValue.class, events::add);
        var table = PgValueTable.$;
        var writer = await(pool.getConnection());
        try {
            var tx = await(writer.begin());
            var connection = new VertxReactiveConnection(writer);
            int unchanged = await(client.withConnection(connection,
                    bound -> bound.createUpdate(table).set(table.tags(), table.tags()).execute()));
            assertEquals(1, unchanged);
            assertTrue(events.isEmpty());
            int changed = await(client.withConnection(connection,
                    bound -> bound.createUpdate(table).set(table.tags(), new String[] { "new" }).execute()));
            assertEquals(1, changed);
            assertEquals(1, events.size());
            assertArrayEquals(new String[] { "old", null }, events.getFirst().getOldEntity().tags());
            assertArrayEquals(new String[] { "new" }, events.getFirst().getNewEntity().tags());
            assertTrue(events.getFirst().isChanged(PgValueProps.TAGS));
            await(tx.rollback());
        } finally {
            await(writer.close());
        }
    }

    @Test
    void suppliesThePgCodecWithNativeUuidAndTimestampArrays() throws Exception {
        UUID id = UUID.randomUUID();
        Instant timestamp = Instant.parse("2020-01-01T00:00:00Z");
        var bindings = List.<Object> of(new TypedList<>("uuid", new Object[] { id }),
                new TypedList<>("timestamptz", new Instant[] { timestamp, null }),
                new TypedList<>("timestamptz", new Instant[0]));
        var rows = await(VertxReactiveConnection.manager(pool).execute(c -> c.select(
                "select ($1::uuid[])[1], ($2::timestamptz[])[1], ($2::timestamptz[])[2], cardinality($3::timestamptz[])",
                bindings)));
        var row = rows.rows().getFirst();
        assertEquals(id, row.get(0));
        assertEquals(timestamp, ((java.time.OffsetDateTime) row.get(1)).toInstant());
        assertNull(row.get(2));
        assertEquals(0, row.get(3));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void bindsBothRootAndGlobalFilterInListsAsPgArrays(boolean padding) throws Exception {
        await(pool.query("create temporary table pg_value(id bigint)").execute());
        await(pool.query("insert into pg_value values (1), (2), (3)").execute());
        var statements = new ArrayList<String>();
        var rootIds = List.of(1L, 2L, 4L);
        var filterIds = List.of(2L, 3L, 5L);
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(PgValue.class))
                .setDialect(new PostgresDialect())
                .setInListPaddingEnabled(padding)
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .addFilters(new Filter<PgValueProps>() {
                    @Override
                    public void filter(FilterArgs<PgValueProps> args) {
                        args.where(args.getTable().id().in(filterIds));
                    }
                })
                .setExecutor((conn, sql, bindings) -> {
                    statements.add(sql);
                    assertEquals(2, bindings.size());
                    assertTrue(bindings.containsAll(List.of(rootIds, filterIds)), bindings.toString());
                    return ReactiveExecutor.DEFAULT.select(conn, sql, bindings);
                }).build();
        var table = PgValueTable.$;
        var query = client.createQuery(table).where(table.id().in(rootIds)).select(table.id());
        assertEquals(List.of(2L), await(query.execute()));
        assertTrue(statements.getFirst().contains("= any($1)"), statements.toString());
        assertTrue(statements.getFirst().contains("= any($2)"), statements.toString());
    }
}
