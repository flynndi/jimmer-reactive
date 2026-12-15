package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.model.pg.JsonWrapper;
import org.babyfish.jimmer.sql.model.pg.JsonWrapperDraft;
import org.babyfish.jimmer.sql.model.pg.JsonWrapperFetcher;
import org.babyfish.jimmer.sql.model.pg.JsonWrapperProps;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.*;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;

class PostgresJsonbTest extends PostgresTestSupport {

    @Test
    void createsProvidersOnlyForUnboundSerializedProperties() throws Exception {
        await(pool.query("create temporary table pg_json_wrapper(id bigint primary key, json_4 jsonb, json_5 jsonb)")
                .execute());
        var created = new ArrayList<ImmutableProp>();
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(JsonWrapper.class))
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setDialect(new VertxPostgresDialect())
                .setScalarProvider(JsonWrapperProps.COMPLEX_LIST, new ScalarProvider<List<List<String>>, String>() {
                    @Override
                    public boolean isJsonScalar() {
                        return true;
                    }

                    @Override
                    public String toSql(List<List<String>> values) {
                        return new JsonArray().add(values.getFirst().getFirst()).encode();
                    }

                    @Override
                    public List<List<String>> toScalar(String value) {
                        return List.of(List.of(new JsonArray(value).getString(0)));
                    }
                })
                .setDefaultJsonProviderCreator(prop -> {
                    created.add(prop);
                    return new ScalarProvider<Map<String, Map<String, String>>, String>() {
                        @Override
                        public boolean isJsonScalar() {
                            return true;
                        }

                        @Override
                        public String toSql(Map<String, Map<String, String>> values) {
                            return new JsonObject().put("db", values.get("item").get("name")).encode();
                        }

                        @Override
                        public Map<String, Map<String, String>> toScalar(String value) {
                            return Map.of("item", Map.of("name", new JsonObject(value).getString("db")));
                        }
                    };
                }).build();
        var entity = JsonWrapperDraft.$.produce(d -> d.setId(1L)
                .setComplexList(List.of(List.of("explicit")))
                .setComplexMap(Map.of("item", Map.of("name", "created"))));
        await(client.save(entity, INSERT_ONLY, APPEND));
        var row = await(pool.query("select json_4 ->> 0, json_5 ->> 'db' from pg_json_wrapper").execute()).iterator().next();
        assertEquals("explicit", row.getString(0));
        assertEquals("created", row.getString(1));
        var loaded = await(client.findById(JsonWrapperFetcher.$.complexList().complexMap(), 1L));
        assertEquals(entity.complexList(), loaded.complexList());
        assertEquals(entity.complexMap(), loaded.complexMap());
        assertEquals(List.of(JsonWrapperProps.COMPLEX_MAP.unwrap()), created);
    }

    @Test
    void roundTripsDriverJsonValuesAndPreservesTheQuestionMarkOperator() throws Exception {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("org.postgresql.util.PGobject"));
        await(pool.query("create temporary table pg_value(id bigint generated always as identity, document jsonb)").execute());
        var statements = new ArrayList<String>();
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(PgValue.class))
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setDialect(new VertxPostgresDialect())
                .setScalarProvider(PgValueProps.DOCUMENT, new JsonText())
                .setExecutor((conn, sql, args) -> {
                    statements.add(sql);
                    return ReactiveExecutor.DEFAULT.select(conn, sql, args);
                }).build();
        var table = PgValueTable.$;
        for (String json : Arrays.asList("{\"items\":[\"?\",2]}", "[1,true]", "\"null\"", "null", null)) {
            var entity = PgValueDraft.$.produce(d -> d.setDocument(json));
            var saved = await(client.save(entity, INSERT_ONLY, APPEND)).getModifiedEntity();
            assertTrue(statements.getLast().contains("$1::jsonb"), statements.toString());
            assertEquals(json, await(client.findById(PgValueFetcher.$.document(), saved.id())).document());
        }
        assertEquals(1, await(pool.query("select id from pg_value where document is null").execute()).size());
        assertEquals(1, await(pool.query("select id from pg_value where document = 'null'::jsonb").execute()).size());
        var objectIds = client.createQuery(table)
                .where(Predicate.sql("%e ? %v", ctx -> ctx.expression(table.document()).value("items")))
                .select(table.id());
        assertEquals(List.of(1L), await(objectIds.execute()));
        assertTrue(statements.getLast().contains(".DOCUMENT ? $1"), statements.toString());
        var scalarIds = client.createQuery(table)
                .where(table.document().in(List.of("\"null\"", "null")))
                .orderBy(table.id()).select(table.id());
        assertEquals(List.of(3L, 4L), await(scalarIds.execute()));
        assertTrue(statements.getLast().contains("= any($1)"), statements.toString());
    }

    @Test
    void genericPostgresDialectRejectsJsonPredicatesAndSelections() throws Exception {
        await(pool.query("create temporary table pg_value (id bigint, document jsonb)").execute());
        await(pool.query("insert into pg_value values (1, '{}'::jsonb)").execute());
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(PgValue.class))
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setDialect(new PostgresDialect())
                .setScalarProvider(PgValueProps.DOCUMENT, new JsonText()).build();
        var table = PgValueTable.$;
        var predicate = client.createQuery(table).where(table.document().eq("{}")).select(table.id());
        var projection = client.createQuery(table).select(table.document());
        for (var query : List.of(predicate, projection)) {
            Throwable cause = assertThrows(java.util.concurrent.ExecutionException.class, () -> await(query.execute()));
            while (cause.getCause() != null) {
                cause = cause.getCause();
            }
            assertInstanceOf(UnsupportedOperationException.class, cause);
            assertTrue(cause.getMessage().contains("VertxPostgresDialect"));
        }
    }

    private static class JsonText implements ScalarProvider<String, String> {
        @Override
        public String toScalar(String json) {
            return json;
        }

        @Override
        public String toSql(String value) {
            return value;
        }

        @Override
        public boolean isJsonScalar() {
            return true;
        }
    }
}
