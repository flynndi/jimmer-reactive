package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.Page;
import org.babyfish.jimmer.sql.ast.query.LockMode;
import org.babyfish.jimmer.sql.ast.query.LockWait;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreTable;
import io.vertx.pgclient.PgException;

class PostgresLockTest extends PostgresSaveSupport {

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void lockStaysOnTheCallersConnectionUntilRollback(boolean paged) throws Exception {
        long id = await(observer.query("insert into store(name) values ('original') returning id")
                .execute()).iterator().next().getLong(0);
        await(observer.query("set lock_timeout = '250ms'").execute());
        var update = observer.query("update store set name = 'changed' where name = 'original'");
        var store = StoreTable.$;
        var client = client(false);
        var writer = await(pool.getConnection());
        try {
            var tx = await(writer.begin());
            try {
                var locked = client.withConnection(new VertxReactiveConnection(writer), bound -> {
                    var query = bound.createQuery(store).where(store.id().eq(id)).select(store.id()).forUpdate();
                    return paged ? query.fetchPage(0, 1).thenApply(Page::getRows) : query.execute();
                });
                assertEquals(List.of(id), await(locked));
                assertTrue(statements.getLast().endsWith(" for update"), statements::toString);

                var skipped = client.withConnection(new VertxReactiveConnection(observer),
                        bound -> bound.createQuery(store).where(store.id().eq(id)).select(store.id())
                                .forUpdate(LockMode.UPDATE, LockWait.SKIP_LOCKED).execute());
                assertEquals(List.of(), await(skipped));
                assertTrue(statements.getLast().endsWith(" for update skip locked"), statements::toString);

                var failure = assertThrows(ExecutionException.class, () -> await(update.execute()));
                assertEquals("55P03", assertInstanceOf(PgException.class, failure.getCause()).getSqlState());
            } finally {
                await(tx.rollback());
            }
            assertEquals(1, await(update.execute()).rowCount());
        } finally {
            await(writer.close());
        }
    }
}
