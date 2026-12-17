package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.provider;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.jackson.v2.ImmutableModuleV2;
import org.babyfish.jimmer.jackson.v3.ImmutableModuleV3;
import org.babyfish.jimmer.jackson.v3.JsonCodecV3;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;
import org.jboss.logmanager.ExtLogRecord;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.JsonEntry;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.JsonEntryDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Tuple;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;

@QuarkusTest
@TestProfile(ExecutionBeansTest.Profile.class)
class ExecutionBeansTest {
    @Inject
    ReactiveJSqlClient defaults;
    @Inject
    Pool pool;
    @Inject
    @ReactiveDataSource("inventory")
    ReactiveJSqlClient inventory;
    @Inject
    @ReactiveDataSource("inventory")
    Pool inventoryPool;
    @Inject
    @ReactiveDataSource("custom")
    ReactiveJSqlClient custom;
    @Inject
    @ReactiveDataSource("custom")
    Pool customPool;
    @Inject
    Profile.Calls calls;
    @Inject
    ObjectMapper mapper2;
    @Inject
    @ReactiveDataSource("inventory")
    JsonMapper mapper3;

    @Test
    void logsOnceAndPassesTheOriginalTransactionConnectionToTheExecutor() throws Exception {
        List<String> messages = new CopyOnWriteArrayList<>();
        var handler = new Handler() {
            public void publish(LogRecord record) {
                messages.add(ExtLogRecord.wrap(record).getFormattedMessage());
            }

            public void flush() {
            }

            public void close() {
            }
        };
        var logger = Logger.getLogger(ReactiveExecutor.class.getName());
        calls.connections.clear();
        var raw = await(inventoryPool.getConnection().toCompletionStage());
        try {
            var tx = await(raw.begin().toCompletionStage());
            await(raw.query("create temporary table jimmer_book as select 1::bigint id, 'Stock'::text name")
                    .execute().toCompletionStage());
            var connection = new VertxReactiveConnection(raw);
            logger.addHandler(handler);
            var book = await(inventory.withConnection(connection, bound -> bound.findById(TempBook.class, 1L)));
            assertEquals("Stock", book.name());
            assertEquals(List.of(connection), calls.connections);
            assertEquals(1, messages.size(), messages::toString);
            assertTrue(messages.getFirst().endsWith(", variables: [1]"), messages::toString);
            assertFalse(messages.getFirst().contains("\n"), messages::toString);
            await(tx.rollback().toCompletionStage());
        } finally {
            logger.removeHandler(handler);
            await(raw.close().toCompletionStage());
        }
    }

    @Test
    void usesEachDataSourcesJsonRulesWithoutModifyingApplicationMappers() throws Exception {
        roundTrip(pool, defaults, "display_name");
        roundTrip(inventoryPool, inventory, "display-name");
        roundTrip(customPool, custom, "DisplayName");
        assertFalse(mapper2.getRegisteredModuleIds().contains(ImmutableModuleV2.MODULE_ID));
        assertTrue(mapper3.registeredModules().stream()
                .noneMatch(m -> ImmutableModuleV3.MODULE_ID.equals(m.getRegistrationId())));
    }

    private static void roundTrip(Pool pool, ReactiveJSqlClient client, String key) throws Exception {
        await(pool.query("create temporary table jr_json_entry(id bigint primary key, payload jsonb not null)")
                .execute().toCompletionStage());
        try {
            var value = new JsonEntry.Payload("Jimmer");
            var entry = JsonEntryDraft.$.produce(d -> d.setId(7L).setPayload(value));
            await(client.saveCommand(entry).setMode(SaveMode.INSERT_ONLY).execute());
            var rows = await(pool.preparedQuery("select payload ->> $1::text from pg_temp.jr_json_entry")
                    .execute(Tuple.of(key)).toCompletionStage());
            assertEquals("Jimmer", rows.iterator().next().getString(0));
            assertEquals(value, await(client.findById(JsonEntry.class, 7L)).payload());
        } finally {
            await(pool.query("drop table if exists pg_temp.jr_json_entry").execute().toCompletionStage());
        }
    }

    public static class Profile implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of(
                    "quarkus.datasource.\"inventory\".db-kind", "postgresql",
                    "quarkus.datasource.\"inventory\".reactive.max-size", "1",
                    "quarkus.jimmer-reactive.\"inventory\".show-sql", "true",
                    "quarkus.jimmer-reactive.\"inventory\".pretty-sql", "true",
                    "quarkus.datasource.\"custom\".db-kind", "postgresql",
                    "quarkus.datasource.\"custom\".reactive.url", "${quarkus.datasource.<default>.reactive.url}",
                    "quarkus.datasource.\"custom\".username", "${quarkus.datasource.<default>.username:}",
                    "quarkus.datasource.\"custom\".password", "${quarkus.datasource.<default>.password:}",
                    "quarkus.datasource.\"custom\".reactive.max-size", "1",
                    "quarkus.jimmer-reactive.\"custom\".dialect", PostgresDialect.class.getName());
        }

        static final class Calls {
            final List<ReactiveConnection> connections = new CopyOnWriteArrayList<>();
        }

        @Produces
        @Singleton
        Calls calls() {
            return new Calls();
        }

        @Produces
        @ReactiveDataSource("inventory")
        ReactiveExecutor executor(Calls calls) {
            return (connection, sql, args) -> {
                calls.connections.add(connection);
                return ReactiveExecutor.DEFAULT.select(connection, sql, args);
            };
        }

        @Produces
        @ReactiveDataSource("inventory")
        SqlFormatter formatter() {
            return SqlFormatter.SIMPLE;
        }

        // Keep the REST mapper available to HTTP while exercising the SQL client's Jackson 2 fallback.
        @Produces
        @ReactiveDataSource(DataSourceUtil.DEFAULT_DATASOURCE_NAME)
        JsonMapper noJackson3ForDefaultSqlClient() {
            return null;
        }

        @Produces
        @Singleton
        ObjectMapper mapper2() {
            return new ObjectMapper().setPropertyNamingStrategy(
                    com.fasterxml.jackson.databind.PropertyNamingStrategies.SNAKE_CASE);
        }

        @Produces
        @Singleton
        @ReactiveDataSource("inventory")
        JsonMapper mapper3() {
            return JsonMapper.builder().propertyNamingStrategy(PropertyNamingStrategies.KEBAB_CASE).build();
        }

        @Produces
        @ReactiveDataSource("custom")
        JsonCodec<JavaType> codec() {
            var mapper = JsonMapper.builder().propertyNamingStrategy(PropertyNamingStrategies.UPPER_CAMEL_CASE).build();
            return new JsonCodecV3(mapper);
        }

        @Produces
        @ReactiveDataSource("custom")
        JsonMapper unused() {
            throw new AssertionError("An explicit JsonCodec should bypass mapper discovery");
        }
    }
}
