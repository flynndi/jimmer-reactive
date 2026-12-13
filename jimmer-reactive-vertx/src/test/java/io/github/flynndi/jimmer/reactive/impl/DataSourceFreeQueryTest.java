package io.github.flynndi.jimmer.reactive.impl;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.SortedMap;

import org.babyfish.jimmer.sql.ScalarProviderManager;
import org.babyfish.jimmer.sql.Serialized;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.filter.CacheableFilter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.github.flynndi.jimmer.reactive.vertx.model.Book;
import io.github.flynndi.jimmer.reactive.vertx.model.BookProps;
import io.github.flynndi.jimmer.reactive.vertx.model.BookTable;

class DataSourceFreeQueryTest {

    static final ReactiveConnectionManager NO_CONNECTION = ReactiveConnectionManager.of(
            () -> {
                throw new AssertionError("Unexpected acquisition");
            },
            connection -> {
                throw new AssertionError("Unexpected release");
            });

    @Test
    void rendersCacheableFilterPredicateWithoutCacheInfrastructure() {
        var client = (ReactiveJSqlClientImplementor) ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Book.class))
                .addFilters(new CacheableFilter<BookProps>() {
                    @Override
                    public void filter(FilterArgs<BookProps> args) {
                        args.where(args.getTable().name().eq("visible"));
                    }

                    @Override
                    public SortedMap<String, Object> getParameters() {
                        throw new AssertionError("No cache keys should be requested");
                    }

                    @Override
                    public boolean isAffectedBy(EntityEvent<?> event) {
                        throw new AssertionError("No cache listener should be registered");
                    }
                }).setConnectionManager(NO_CONNECTION).build();
        var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, BookTable.$).select(BookTable.$.id()));
        assertEquals("select tb_1_.ID from BOOK tb_1_ where tb_1_.NAME = ?", plan.sql());
        assertEquals(List.of("visible"), plan.variables());
    }

    @Serialized
    record Payload(String name) {
    }

    @Test
    @SuppressWarnings("unchecked")
    void mappingJsonWithoutDatabindFailsOnlyOnValueConversion() {
        var providers = new ScalarProviderManager(new VertxPostgresDialect(), new DeferredJsonCodec());
        var provider = (ScalarProvider<Payload, String>) providers.getProvider(Payload.class);
        assertTrue(provider.isJsonScalar());
        assertEquals(String.class, provider.getSqlType());
        var read = assertThrows(IllegalStateException.class, () -> provider.toScalar("{}"));
        assertTrue(read.getMessage().contains("Jackson Databind"));
        var write = assertThrows(IllegalStateException.class, () -> provider.toSql(new Payload("entry")));
        assertTrue(write.getMessage().contains("Jackson Databind"));
    }

    @Test
    void preparesBookQueryWithoutJdbcOrDatabind() {
        for (String name : List.of(
                "org.postgresql.util.PGobject",
                "com.fasterxml.jackson.databind.ObjectMapper",
                "tools.jackson.databind.ObjectMapper")) {
            assertThrows(ClassNotFoundException.class, () -> Class.forName(name), name);
        }

        var client = (ReactiveJSqlClientImplementor) ReactiveJSqlClient.newBuilder()
                .setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(Book.class))
                .setConnectionManager(NO_CONNECTION).build();
        var book = BookTable.$;
        var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, book)
                .where(book.name().eq("Jimmer"))
                .select(book.id()));
        assertEquals("select tb_1_.ID from BOOK tb_1_ where tb_1_.NAME = ?", plan.sql());
        assertEquals(List.of("Jimmer"), plan.variables());
        assertEquals(List.of(plan.sql().length()), plan.variablePositions());

        var codec = new DeferredJsonCodec().withCustomizations();
        var failure = assertThrows(IllegalStateException.class, codec::writer);
        assertTrue(failure.getMessage().contains("Jackson Databind"));
        assertThrows(IllegalStateException.class, () -> codec.readerFor(Book.class));
    }
}
