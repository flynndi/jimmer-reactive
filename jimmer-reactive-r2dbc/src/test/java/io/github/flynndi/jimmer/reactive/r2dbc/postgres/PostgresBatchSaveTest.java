package io.github.flynndi.jimmer.reactive.r2dbc.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.r2dbc.spi.R2dbcDataIntegrityViolationException;

class PostgresBatchSaveTest extends PostgresTestSupport {

    private static final String INSERT = "insert into pg_temp.sys_user(account) values ($1) ";

    @BeforeEach
    void createUsers() throws Exception {
        await(db.update("""
                create temporary table sys_user(
                    id bigint generated always as identity primary key, account text unique, description text
                )
                """, List.of()));
    }

    @Test
    void preservesEmptyReturningSlotsInParameterOrder() throws Exception {
        var sql = INSERT + "on conflict do nothing returning account";
        assertTrue(await(db.selectBatch(sql, List.of())).isEmpty());
        var results = await(db.selectBatch(sql, List.of(List.of("A"), List.of("A"), List.of("B"))));
        assertEquals(List.of(List.of("A"), List.of(), List.of("B")), results.stream()
                .map(ReactiveResultSet::rows).map(rows -> rows.stream().map(row -> row.get(0)).toList()).toList());
    }

    @Test
    void stopsAtFirstErrorWithoutSubmittingTheNextGroup() throws Exception {
        var failure = assertThrows(ExecutionException.class, () -> await(db.selectBatch(
                INSERT + "returning id", List.of(List.of("A"), List.of("A"), List.of("B")))));
        assertInstanceOf(R2dbcDataIntegrityViolationException.class, failure.getCause());
        var rows = await(db.select("select account from pg_temp.sys_user", List.of())).rows();
        assertEquals(List.of("A"), rows.stream().map(row -> row.get(0)).toList());
    }

    @Test
    void cancellationDrainsTheCurrentInsertAndPreventsTheNextOne() throws Exception {
        var started = new CompletableFuture<Void>();
        var resume = new CompletableFuture<Void>();
        var released = new CompletableFuture<Void>();
        var client = clientBuilder(SysUser.class)
                .setConnectionManager(ReactiveConnectionManager.of(
                        () -> CompletableFuture.completedFuture(db),
                        used -> {
                            released.complete(null);
                            return CompletableFuture.completedFuture(null);
                        }))
                .setExecutor(new R2dbcReactiveExecutor(new ReactiveExecutor() {
                    @Override
                    public CompletionStage<ReactiveResultSet> select(ReactiveConnection c, String sql, List<Object> args) {
                        var inFlight = DEFAULT.select(c, sql, args);
                        started.complete(null);
                        return inFlight.thenCompose(result -> resume.thenApply(ignored -> result));
                    }

                    @Override
                    public CompletionStage<List<ReactiveResultSet>> selectBatch(
                            ReactiveConnection c, String sql, List<List<Object>> rows) {
                        throw new AssertionError("R2DBC must execute each INSERT individually");
                    }
                })).build();
        var users = List.of(SysUserDraft.$.produce(d -> d.setAccount("A")),
                SysUserDraft.$.produce(d -> d.setAccount("B")));
        var result = client.saveEntitiesCommand(users).setMode(SaveMode.INSERT_ONLY).execute().toCompletableFuture();
        await(started);
        assertTrue(result.cancel(false));
        assertFalse(released.isDone());
        resume.complete(null);
        await(released);
        var rows = await(db.select("select account from pg_temp.sys_user", List.of())).rows();
        assertEquals(List.of("A"), rows.stream().map(row -> row.get(0)).toList());
    }

    @Test
    void matchesGeneratedIdsAcrossDifferentInsertShapes() throws Exception {
        var client = clientBuilder(SysUser.class).build();
        var users = List.of(SysUserDraft.$.produce(d -> d.setAccount("A")),
                SysUserDraft.$.produce(d -> d.setAccount("B").setDescription(null)),
                SysUserDraft.$.produce(d -> d.setAccount("C")));
        var result = await(client.saveEntitiesCommand(users).setMode(SaveMode.INSERT_ONLY).execute());
        var rows = await(db.select("select id, account from pg_temp.sys_user order by account", List.of())).rows();
        assertEquals(users.size(), result.getAffectedRowCount(SysUser.class));
        for (int i = 0; i < users.size(); i++) {
            var item = result.getItems().get(i);
            assertSame(users.get(i), item.getOriginalEntity());
            assertEquals(rows.get(i).get(0), item.getModifiedEntity().id());
            assertEquals(rows.get(i).get(1), item.getModifiedEntity().account());
        }
    }
}
