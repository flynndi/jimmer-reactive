package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.model.*;
import io.vertx.pgclient.spi.PgDriver;
import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.LikeMode;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class PostgresBookQueryTest extends PostgresTestSupport {

    private static final String TITLE = "Jimmer's ? 响应式";
    private static final BookTable BOOK = BookTable.$;

    private record Scenario(String title, boolean withName, List<Long> ids) {}

    private final List<String> statements = new ArrayList<>();
    private final List<List<Object>> parameters = new ArrayList<>();
    private ReactiveJSqlClient client;

    @BeforeEach
    void createBooks() throws Exception {
        await(pool.query("create temporary table book (id bigint primary key, name text not null)").execute());
        client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Book.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool, PgDriver.INSTANCE))
                .setExecutor((connection, sql, bindings) -> {
                    statements.add(sql);
                    parameters.add(bindings);
                    return ReactiveExecutor.DEFAULT.select(connection, sql, bindings);
                }).build();
    }

    @Test
    void bindsValuesAndLoadsOnlySelectedBookFields() throws Exception {
        await(pool.query("insert into pg_temp.book values " +
                "(2, 'Jimmer''s ? 响应式'), (1, 'Jimmer''s ? 响应式'), (3, 'Other')").execute());
        for (var scenario : List.of(new Scenario(TITLE, true, List.of(1L, 2L)),
                new Scenario(TITLE, false, List.of(1L, 2L)), new Scenario("missing", true, List.of()))) {
            var books = await(client.createQuery(BOOK)
                    .where(BOOK.name().eq(scenario.title()), BOOK.id().gt(0L))
                    .orderBy(BOOK.id().asc())
                    .select(BOOK.fetch(BookFetcher.$.name(scenario.withName()))).execute());
            String columns = scenario.withName() ? "tb_1_.ID, tb_1_.NAME" : "tb_1_.ID";
            assertEquals("select " + columns + " from BOOK tb_1_ where tb_1_.NAME = $1 and tb_1_.ID > $2 " +
                    "order by tb_1_.ID asc", statements.getLast());
            assertEquals(List.of(scenario.title(), 0L), parameters.getLast());
            assertEquals(scenario.ids(), books.stream().map(Book::id).toList());
            for (var book : books) {
                assertEquals(scenario.withName(), ImmutableObjects.isLoaded(book, BookProps.NAME));
                if (scenario.withName()) {
                    assertEquals(TITLE, book.name());
                }
            }
        }
        var groups = await(client.createQuery(BOOK).groupBy(BOOK.name())
                .having(Expression.rowCount().gt(1L)).select(BOOK.name(), Expression.rowCount()).execute());
        assertTrue(statements.getLast().contains(" group by tb_1_.NAME having "), statements::toString);
        assertTrue(statements.getLast().endsWith(" > $1"), statements::toString);
        assertEquals(List.of(1L), parameters.getLast());
        assertEquals(1, groups.size());
        assertEquals(TITLE, groups.getFirst().get_1());
        assertEquals(2L, groups.getFirst().get_2());

        var names = await(client.createQuery(BOOK).orderBy(BOOK.name()).select(BOOK.name()).distinct().execute());
        // PostgreSQL installations can use different collations.
        assertEquals(2, names.size());
        assertEquals(Set.of(TITLE, "Other"), Set.copyOf(names));
        assertEquals("select distinct tb_1_.NAME from BOOK tb_1_ order by tb_1_.NAME asc", statements.getLast());
        assertEquals(List.of(3L), await(client.createQuery(BOOK).selectCount().execute()));
        assertEquals(List.of(List.of(TITLE, 0L), List.of(TITLE, 0L), List.of("missing", 0L),
                List.of(1L), List.of(), List.of()), parameters);
    }

    @Test
    void bindsEscapedPercentAndWildcardPatterns() throws Exception {
        await(pool.query("insert into pg_temp.book values " +
                "(1, 'a%tail'), (2, 'aXtail'), (3, 'a_tail'), (4, 'a')").execute());

        var literalPercent = await(client.createQuery(BOOK).where(BOOK.name().like("a\\%"))
                .orderBy(BOOK.id()).select(BOOK.id()).execute());
        assertEquals(List.of(1L), literalPercent);
        assertEquals(List.of("%a\\%%"), parameters.getFirst());

        var wildcard = await(client.createQuery(BOOK).where(BOOK.name().like("a_%", LikeMode.EXACT))
                .orderBy(BOOK.id()).select(BOOK.id()).execute());
        assertEquals(List.of(1L, 2L, 3L), wildcard);
        assertEquals(List.of("a_%"), parameters.getLast());
        assertEquals(List.of(
                "select tb_1_.ID from BOOK tb_1_ where tb_1_.NAME like $1 order by tb_1_.ID asc",
                "select tb_1_.ID from BOOK tb_1_ where tb_1_.NAME like $1 order by tb_1_.ID asc"
        ), statements);
    }
}
