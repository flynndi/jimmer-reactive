package io.github.flynndi.jimmer.reactive.r2dbc.postgres;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.model.provider.ResolverNode;
import org.babyfish.jimmer.sql.model.provider.ResolverNodeFetcher;
import org.babyfish.jimmer.sql.model.provider.ResolverNodeTable;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.testing.PostgresDemand;
import reactor.core.publisher.Mono;

class PostgresOrmTest extends PostgresTestSupport {

    private final List<String> sql = new ArrayList<>();
    private final List<List<Object>> bindings = new ArrayList<>();
    private ReactiveJSqlClient client;
    private int borrowed;
    private int released;

    @BeforeEach
    void createClient() {
        client = clientBuilder(Book.class, BookStore.class, Author.class, Country.class, SysUser.class)
                .setExecutor(new R2dbcReactiveExecutor((connection, statement, args) -> {
                    sql.add(statement);
                    bindings.add(args);
                    return ReactiveExecutor.DEFAULT.select(connection, statement, args);
                }))
                .addFilters(new Filter<BookProps>() {
                    @Override
                    public void filter(FilterArgs<BookProps> args) {
                        args.where(args.getTable().name().ne("hidden"));
                    }
                })
                .setConnectionManager(ReactiveConnectionManager.of(() -> {
                    assertEquals(borrowed, released);
                    borrowed++;
                    return completedFuture(db);
                }, used -> {
                    assertSame(db, used);
                    released++;
                    return completedFuture(null);
                }))
                .build();
    }

    @Test
    void rejectsFollowUpQueriesBeforeOpeningTheRootPortal() throws Exception {
        var streaming = clientBuilder(ResolverNode.class).build();
        var node = ResolverNodeTable.$;
        try (var probe = new PostgresDemand(db)) {
            await(Mono.from(connection.beginTransaction()).toFuture());
            try (AutoCloseable rollback = () -> await(Mono.from(connection.rollbackTransaction()).toFuture())) {
                await(db.update("create temporary view resolver_node as select n as id, 1::bigint as parent_id, " +
                        "'root'::text as name from (" + probe.sql(3) + ") nodes", List.of()));
                for (var fields : List.of(ResolverNodeFetcher.$.label(),
                        ResolverNodeFetcher.$.parent(ResolverNodeFetcher.$.name()))) {
                    var sink = new ManualSubscriber<ResolverNode>();
                    streaming.createQuery(node).select(node.fetch(fields)).stream(2).subscribe(sink);
                    try {
                        sink.request(1);
                        sink.awaitTerminal(Duration.ofSeconds(10));
                        assertInstanceOf(UnsupportedOperationException.class, sink.failure());
                        assertEquals(0, sink.itemCount());
                    } finally {
                        if (sink.terminals() == 0)
                            sink.cancel();
                    }
                }
                // Any root read from this view advances the sequence, even if no item reaches the sink.
                probe.assertStable(0);
                assertTrue(db.isTransactionActive());
                assertEquals(List.of(1L, 2L, 3L), await(streaming.createQuery(node).select(node.id()).execute()));
                probe.assertStable(3);
            }
        }
    }

    @Test
    void findByIdAppliesRootFilterAndFetchesStoreOnTheSameConnection() throws Exception {
        var visible = UUID.randomUUID();
        var hidden = UUID.randomUUID();
        var store = UUID.randomUUID();
        await(db.update("create temporary table book_store(id uuid primary key, name text)", List.of()));
        await(db.update("create temporary table book(id uuid primary key, name text, store_id uuid)", List.of()));
        await(db.update("insert into pg_temp.book_store values ($1, 'Downtown')", List.of(store)));
        await(db.update("insert into pg_temp.book values ($1, 'Jimmer', $2), ($3, 'hidden', null)",
                List.of(visible, store, hidden)));

        var fetch = BookFetcher.$.name().store(BookStoreFetcher.$.name());
        var book = await(client.findById(fetch, visible));
        assertEquals(visible, book.id());
        assertEquals("Jimmer", book.name());
        assertFalse(ImmutableObjects.isLoaded(book, BookProps.PRICE));
        assertEquals(store, book.store().id());
        assertEquals("Downtown", book.store().name());
        assertReleased(1);

        assertNull(await(client.findById(fetch, hidden)));
        assertReleased(2);
        assertNull(await(client.findById(fetch, UUID.randomUUID())));
        assertReleased(3);
    }

    @Test
    void jimmerReadersSeeBothColumnsAndATypedNullAfterMapping() throws Exception {
        await(db.update("create temporary table sys_user(id bigint, description text)", List.of()));
        await(db.update("insert into pg_temp.sys_user values (42, null)", List.of()));
        var user = SysUserTable.$;
        var type = Expression.string().sql("pg_typeof(%v)::text",
                ctx -> ctx.value(new DbLiteral.DbNull(UUID.class)));
        var row = await(client.createQuery(user).select(user.id(), user.description(), type).fetchOne());
        assertEquals(42L, row.get_1());
        assertNull(row.get_2());
        assertEquals("uuid", row.get_3());
        assertReleased(1);
    }

    @Test
    void insertReturnsGeneratedIdentityAndCanBeReadBack() throws Exception {
        await(db.update("""
                create temporary table sys_user(
                    id bigint generated always as identity (start with 41) primary key,
                    description text
                )
                """, List.of()));
        var user = SysUserDraft.$.produce(draft -> draft.setDescription("saved"));
        var result = await(client.saveCommand(user).setMode(SaveMode.INSERT_ONLY).execute());
        assertEquals(1, result.getAffectedRowCount(SysUser.class));
        assertEquals(41L, result.getModifiedEntity().id());
        assertReleased(1);

        var saved = await(client.findById(SysUserFetcher.$.description(), result.getModifiedEntity().id()));
        assertEquals(41L, saved.id());
        assertEquals("saved", saved.description());
        assertEquals(List.of(
                "insert into SYS_USER(DESCRIPTION) values($1) returning ID",
                "select tb_1_.ID, tb_1_.DESCRIPTION from SYS_USER tb_1_ where tb_1_.ID = $1"), sql);
        assertEquals(List.of(List.of("saved"), List.of(41L)), bindings);
        assertReleased(2);
    }

    private void assertReleased(int operations) {
        assertEquals(operations, borrowed);
        assertEquals(operations, released);
    }
}
