package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.Reader;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.UuidNode;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.UuidNodeFetcher;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;
import io.vertx.sqlclient.Tuple;

class PostgresScalarProviderTest extends PostgresSaveSupport {

    @Test
    void propertyFactoriesConvertPredicatesAndReadsAfterExplicitBindings() throws Exception {
        record Prefix(String value) implements ScalarProvider<String, String> {
            @Override
            public String toSql(String name) {
                return value + name;
            }

            @Override
            public String toScalar(String name) {
                return name.substring(value.length());
            }
        }
        var client = clientBuilder(false)
                .addPropScalarProviderFactory(prop -> {
                    assertNotEquals(StoreProps.WEBSITE.unwrap(), prop);
                    return prop.equals(StoreProps.NAME.unwrap()) ? new Prefix("db/") : null;
                })
                .addPropScalarProviderFactory(prop -> prop.equals(StoreProps.WEBSITE.unwrap()) ? new Prefix("x") : null)
                .setScalarProvider(StoreProps.WEBSITE, new Prefix("https://"))
                .build();
        await(observer.query("insert into store(name, website) values ('db/north', 'https://example.org')").execute());
        var table = StoreTable.$;
        var store = await(client.createQuery(table)
                .where(table.name().eq("north"), table.website().eq("example.org"))
                .select(table).fetchOne());
        assertEquals("north", store.name());
        assertEquals("example.org", store.website());
    }

    private ReactiveJSqlClient withNameProvider(ScalarProvider<?, ?> provider) {
        return ReactiveJSqlClient.newBuilder()
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setEntityManager(new EntityManager(Store.class, StoreBook.class))
                .setScalarProvider(StoreProps.NAME, provider)
                .build();
    }

    @Test
    void convertsOncePerWritePredicateAndRead() throws Exception {
        var writes = new AtomicInteger();
        var reads = new AtomicInteger();
        var client = withNameProvider(new ScalarProvider<String, String>() {
            public String toSql(String name) {
                writes.incrementAndGet();
                return "db/" + name;
            }

            public String toScalar(String value) {
                reads.incrementAndGet();
                return value.substring(3);
            }
        });
        var saved = await(client.save(StoreDraft.$.produce(d -> d.setName("north")), INSERT_ONLY, APPEND));
        assertEquals(1, writes.get());
        assertEquals(0, reads.get());
        assertEquals("north", saved.getModifiedEntity().name());
        assertEquals("db/north", await(observer.query("select name from store").execute()).iterator().next().getString(0));
        var table = StoreTable.$;
        var name = await(client.createQuery(table).where(table.name().eq("north")).select(table.name()).fetchOne());
        assertEquals("north", name);
        assertEquals(2, writes.get());
        assertEquals(1, reads.get());
        var names = await(client.createQuery(table)
                .where(table.name().nullableIn(Arrays.asList(null, "north", "south")))
                .select(table.name()).execute());
        assertEquals(List.of("north"), names);
        assertEquals(4, writes.get());
        assertEquals(2, reads.get());
    }

    @Test
    void bindsBothRangeBoundsAndTheNativeSqlLiteralOnce() throws Exception {
        var names = new ArrayList<String>();
        var uuidWrites = new AtomicInteger();
        var client = ReactiveJSqlClient.newBuilder()
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setEntityManager(new EntityManager(Store.class, StoreBook.class))
                .setScalarProvider(StoreProps.NAME, new ScalarProvider<String, String>() {
                    public String toSql(String name) {
                        names.add(name);
                        return "z/" + name;
                    }

                    public String toScalar(String value) {
                        return value.substring(2);
                    }
                })
                .addScalarProvider(new ScalarProvider<UUID, UUID>() {
                    public UUID toSql(UUID value) {
                        uuidWrites.incrementAndGet();
                        return value.getMostSignificantBits() == 0 ? null
                                : new UUID(value.getMostSignificantBits() + 1, value.getLeastSignificantBits());
                    }

                    public UUID toScalar(UUID value) {
                        return value;
                    }
                })
                .build();
        await(observer.query("insert into store(name) values ('z/middle')").execute());
        var table = StoreTable.$;
        var value = new UUID(4, 2);
        var literal = Expression.any().sql(UUID.class, "cast(%e as uuid)", Expression.value(value));
        var result = await(client.createQuery(table).where(table.name().between("first", "south"))
                .select(literal).execute());
        assertEquals(List.of("first", "south"), names);
        assertEquals(1, uuidWrites.get());
        assertEquals(List.of(new UUID(5, 2)), result);
        var nullType = Expression.string().sql("pg_typeof(%e)::text", Expression.value(new UUID(0, 0)));
        assertEquals("uuid", await(client.createQuery(table).select(nullType).fetchOne()));
        assertEquals(2, uuidWrites.get());
    }

    @Test
    void usesJimmersUuidByStringProviderForIdsAndForeignKeys() throws Exception {
        await(observer.query("create table uuid_node(id text primary key, parent_id text references uuid_node)").execute());
        UUID parent = UUID.randomUUID(), child = UUID.randomUUID();
        await(observer.preparedQuery("insert into uuid_node values ($1, null), ($2, $1)")
                .execute(Tuple.of(parent.toString(), child.toString())));
        var client = ReactiveJSqlClient.newBuilder()
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setEntityManager(new EntityManager(UuidNode.class))
                .addScalarProvider(ScalarProvider.uuidByString())
                .build();
        var node = await(client.findById(UuidNodeFetcher.$.parentId(), child));
        assertEquals(child, node.id());
        assertEquals(parent, node.parentId());
    }

    @Test
    void reportsThePropertyAndOriginalCauseInBothDirections() throws Exception {
        var failure = new IllegalArgumentException("invalid store name");
        var client = withNameProvider(new ScalarProvider<String, String>() {
            public String toSql(String name) {
                throw failure;
            }

            public String toScalar(String value) {
                throw failure;
            }
        });
        var store = StoreDraft.$.produce(d -> d.setName("north"));
        var write = assertThrows(CompletionException.class,
                () -> client.save(store, INSERT_ONLY, APPEND).toCompletableFuture().join());
        assertSame(failure, scalarFailure(write).getCause());
        await(observer.query("insert into store(name) values ('north')").execute());
        var read = assertThrows(CompletionException.class,
                () -> client.createQuery(StoreTable.$).select(StoreTable.$.name()).fetchOne().toCompletableFuture().join());
        assertSame(failure, scalarFailure(read).getCause());
    }

    @Test
    void rejectsReadersThatRequireAJdbcStatement() throws Exception {
        record DriverValue(String text) {
        }
        var client = withNameProvider(new ScalarProvider<String, DriverValue>() {
            public DriverValue toSql(String name) {
                return new DriverValue(name);
            }

            public String toScalar(DriverValue value) {
                return value.text();
            }

            public Reader<DriverValue> reader() {
                return new Reader<>() {
                    public DriverValue read(ResultSet rs, Context ctx) throws SQLException {
                        rs.getStatement().getConnection();
                        return new DriverValue(rs.getString(ctx.col()));
                    }

                    public void skip(Context ctx) {
                        ctx.col();
                    }
                };
            }
        });
        await(observer.query("insert into store(name) values ('north')").execute());
        var read = assertThrows(CompletionException.class,
                () -> client.createQuery(StoreTable.$).select(StoreTable.$.name()).fetchOne().toCompletableFuture().join());
        assertTrue(scalarFailure(read).getCause().getMessage().contains("getStatement"));
    }

    private static ExecutionException scalarFailure(CompletionException error) {
        var cause = assertInstanceOf(ExecutionException.class, error.getCause());
        assertTrue(cause.getMessage().contains(StoreProps.NAME.unwrap().toString()), cause::getMessage);
        return cause;
    }
}
