package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.Store;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreFetcher;
import io.vertx.sqlclient.Tuple;

class PostgresEntityLockTest extends PostgresSaveSupport {

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void onlyRequestedIdsStayLockedUntilTheTransactionEnds(boolean multiple) throws Exception {
        await(observer.query("insert into store(name) values ('first'), ('second'), ('ordinary')").execute());
        var writer = await(pool.getConnection());
        try {
            var owner = await(observer.begin());
            var ordinary = await(client(false).withConnection(new VertxReactiveConnection(observer), bound -> {
                var entities = bound.getEntities();
                var locked = entities.forUpdate();
                var targets = multiple ? locked.findByIds(StoreFetcher.$.name(), List.of(101L, 102L))
                        : locked.findById(Store.class, 101L).thenApply(List::of);
                return targets.thenCompose(rows -> {
                    assertEquals(multiple ? List.of(101L, 102L) : List.of(101L),
                            rows.stream().map(Store::id).sorted().toList());
                    return entities.findById(Store.class, 103L);
                });
            }));
            assertEquals("ordinary", ordinary.name());
            assertTrue(statements.getFirst().endsWith(" for update"), statements::toString);
            assertFalse(statements.getLast().contains(" for update"), statements::toString);

            var contender = await(writer.begin());
            var free = await(writer.query("select id from store order by id for update skip locked").execute());
            assertEquals(multiple ? List.of(103L) : List.of(102L, 103L),
                    free.stream().map(row -> row.getLong(0)).toList());

            int pid = await(writer.query("select pg_backend_pid()").execute()).iterator().next().getInteger(0);
            var update = writer.query("update store set name = 'changed' where id = 101").execute();
            awaitBlockedWriter(pid);
            assertFalse(update.isComplete());
            await(owner.commit());
            assertEquals(1, await(update).rowCount());
            await(contender.commit());
            assertEquals("changed", await(observer.query("select name from store where id = 101")
                    .execute()).iterator().next().getString(0));
        } finally {
            if (observer.transaction() != null)
                await(observer.transaction().rollback());
            if (writer.transaction() != null)
                await(writer.transaction().rollback());
            await(writer.close());
        }
    }

    private void awaitBlockedWriter(int pid) throws Exception {
        // An incomplete future alone cannot distinguish lock contention from a query still in transit.
        var blocked = observer.preparedQuery("select pg_backend_pid() = any(pg_blocking_pids($1))");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        do {
            if (await(blocked.execute(Tuple.of(pid))).iterator().next().getBoolean(0)) {
                return;
            }
        } while (System.nanoTime() < deadline);
        fail("PostgreSQL did not report the entity transaction blocking the writer");
    }
}
