package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.ast.tuple.Tuple3;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.steam.Game;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.steam.GameTable;
import io.github.flynndi.jimmer.reactive.vertx.model.save.Store;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBook;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreTable;
import io.vertx.pgclient.PgException;

class PostgresInsertFromSelectTest extends PostgresSaveSupport {

    private static final GameTable GAME = GameTable.$;
    private static final StoreTable STORE = StoreTable.$;
    private ReactiveJSqlClient client;

    @BeforeEach
    void createSource() throws Exception {
        await(observer.query("""
                create table steam_game(id text primary key, app_id int unique);
                insert into steam_game values ('a', 1), ('b', 2), ('a-copy', 9)
                """).execute());
        client = clientBuilder(false, Game.class, Store.class, StoreBook.class)
                .setExecutor(new ReactiveExecutor() {
                    @Override
                    public CompletionStage<ReactiveResultSet> select(ReactiveConnection con, String sql, List<Object> args) {
                        statements.add(sql);
                        return DEFAULT.select(con, sql, args);
                    }

                    @Override
                    public CompletionStage<Integer> update(ReactiveConnection con, String sql, List<Object> args) {
                        statements.add(sql);
                        return DEFAULT.update(con, sql, args);
                    }
                }).build();
    }

    private static ReactiveMutableInsert<?> stores(ReactiveJSqlClient sql) {
        var source = sql.createBaseQuery(GAME).where(GAME.appId().le(2)).addSelect(GAME.id()).asBaseTable();
        return sql.createInsert(STORE, source).set(STORE.name(), source.get_1());
    }

    @Test
    void oneStatementAndRollbackUseTheExternalConnection() throws Exception {
        var rollback = new IllegalStateException("rollback");
        var failure = assertThrows(ExecutionException.class, () -> transaction(client, sql -> stores(sql).execute()
                .thenApply(count -> {
                    assertEquals(2, count);
                    throw rollback;
                })));
        assertSame(rollback, failure.getCause());
        assertEquals(1, statements.size());
        String sql = statements.getFirst().toLowerCase();
        assertTrue(sql.startsWith("insert into store") && sql.contains("select") && sql.contains("$1"), sql);
        assertEquals(0, await(observer.query("select * from store").execute()).size());
    }

    @Test
    void returningReadsGeneratedIdsAndDefaultsByKey() throws Exception {
        var rows = await(stores(client).returning(STORE.id(), STORE.name(), STORE.website()).execute());
        assertEquals(1, statements.size());
        assertTrue(statements.getFirst().toLowerCase().contains("returning"));
        var byName = rows.stream().collect(Collectors.toMap(Tuple3::get_2, Tuple3::get_1));
        assertEquals(List.of("a", "b"), byName.keySet().stream().sorted().toList());
        assertEquals(List.of(101L, 102L), byName.values().stream().sorted().toList());
        rows.forEach(row -> assertEquals("omitted", row.get_3()));
        for (var row : await(observer.query("select name, id from store").execute())) {
            assertEquals(row.getLong(1), byName.get(row.getString(0)));
        }
    }

    private static ReactiveMutableInsert<?> copies(ReactiveJSqlClient sql, int increment) {
        var source = sql.createBaseQuery(GAME).where(GAME.appId().le(2))
                .addSelect(GAME.id().concat("-copy")).addSelect(GAME.appId().plus(increment)).asBaseTable();
        return sql.createInsert(GAME, source).set(GAME.id(), source.get_1()).set(GAME.appId(), source.get_2())
                .onConflictDoNothing(GAME.id());
    }

    @Test
    void onlyTheSelectedKeyIsIgnoredAndSkippedRowsAreExcluded() throws Exception {
        assertEquals(List.of(new Tuple2<>("b-copy", 12)),
                await(copies(client, 10).returning(GAME.id(), GAME.appId()).execute()));
        assertEquals(0, await(copies(client, 10).execute()));
        assertEquals(Map.of("a-copy", 9, "b-copy", 12), copiesFromDatabase());
        await(observer.query("delete from steam_game where id = 'b-copy'").execute());
        var error = assertThrows(ExecutionException.class, () -> await(copies(client, 7).execute()));
        assertEquals("23505", assertInstanceOf(PgException.class, error.getCause()).getSqlState());
        assertEquals(Map.of("a-copy", 9), copiesFromDatabase());
    }

    @Test
    void oneUpsertUpdatesAndInsertsAtomically() throws Exception {
        var rollback = new IllegalStateException("rollback");
        var error = assertThrows(ExecutionException.class, () -> transaction(client, sql -> {
            var source = sql.createBaseQuery(GAME).where(GAME.appId().le(2))
                    .addSelect(GAME.id().concat("-copy")).addSelect(GAME.appId().plus(10)).asBaseTable();
            return sql.createUpsert(GAME, source).key(GAME.id(), source.get_1()).merge(GAME.appId(), source.get_2())
                    .execute().thenCompose(count -> {
                        assertEquals(2, count);
                        return sql.createQuery(GAME).where(GAME.appId().gt(2)).orderBy(GAME.id())
                                .select(GAME.id(), GAME.appId()).execute();
                    }).thenApply(rows -> {
                        assertEquals(List.of(new Tuple2<>("a-copy", 11), new Tuple2<>("b-copy", 12)), rows);
                        throw rollback;
                    });
        }));
        assertSame(rollback, error.getCause());
        assertEquals(2, statements.size());
        String sql = statements.getFirst().toLowerCase();
        assertTrue(sql.contains("on conflict") && sql.contains("do update") && sql.contains("excluded.app_id"), sql);
        assertEquals(Map.of("a-copy", 9), copiesFromDatabase());
    }

    private Map<String, Integer> copiesFromDatabase() throws Exception {
        return await(observer.query("select id, app_id from steam_game where app_id > 2").execute())
                .stream().collect(Collectors.toMap(row -> row.getString(0), row -> row.getInteger(1)));
    }
}
