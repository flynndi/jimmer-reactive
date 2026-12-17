package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.cache;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

import jakarta.inject.Inject;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.*;
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.ReadingMember;
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.ReadingMemberProps;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.FilterFolder;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.FilterFolderProps;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.FilterFolderTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.support.TestCache;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.test.junit.QuarkusTest;
import io.vertx.sqlclient.Pool;

@QuarkusTest
class PreciseCacheInvalidationTest {

    @Inject
    Pool pool;

    @Test
    void onlyReplaceTheMarkerOfTheCommandWithCompleteEvents() throws Exception {
        var keys = new LinkedHashMap<ImmutableProp, Set<?>>();
        var sink = new ReactiveCacheInvalidator() {
            int clears;

            public CompletionStage<Void> invalidateAll() {
                clears++;
                return completedFuture(null);
            }

            public CompletionStage<Void> invalidateKeys(ImmutableType type, ImmutableProp prop, Set<?> ids, String reason) {
                keys.put(prop != null ? prop : type.getIdProp(), ids);
                return completedFuture(null);
            }
        };
        var operator = new ReactiveTransactionCacheOperator("precise", "pg_temp", 32, sink);
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(FilterFolder.class, ReadingMember.class))
                .setDialect(new VertxPostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setTransactionCacheOperator(operator)
                .setCacheFactory("precise", new ReactiveCacheFactory() {
                    public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
                        return new TestCache();
                    }

                    public ReactiveCache<?, ?> createAssociatedIdCache(ImmutableProp prop) {
                        return new TestCache();
                    }

                    public ReactiveCache<?, ?> createAssociatedIdListCache(ImmutableProp prop) {
                        return new TestCache();
                    }
                })
                .build();
        client.getTriggers(true).addAssociationListener(event -> {
        });
        var folder = FilterFolderTable.$;
        var raw = await(pool.getConnection().toCompletionStage());
        try {
            var conn = new VertxReactiveConnection(raw);
            var tx = await(raw.begin().toCompletionStage());
            await(operator.initialize(conn));
            await(raw
                    .query("""
                            create temporary table jr_filter_folder(id bigint primary key, name text, parent_id bigint);
                            insert into jr_filter_folder values (1, 'old', null), (2, 'new', null), (3, 'child', 1);
                            create temporary table jr_member_follow(member_id bigint, followed_id bigint, primary key(member_id, followed_id))
                            """)
                    .execute().toCompletionStage());
            await(client.withConnection(conn, sql -> sql.createUpdate(folder)
                    .set(folder.parent().id(), 2L).where(folder.id().eq(3L)).execute()));
            await(client.withConnection(conn, sql -> sql.getAssociations(ReadingMemberProps.FOLLOWING)
                    .reverse().insert(9L, 8L)));
            int unchanged = await(client.withConnection(conn, sql -> sql.getAssociations(ReadingMemberProps.FOLLOWING)
                    .insertIfAbsent(8L, 9L)));
            assertEquals(0, unchanged);
            await(tx.commit().toCompletionStage());

            tx = await(raw.begin().toCompletionStage());
            assertEquals(4, await(operator.flush(conn)));
            await(tx.commit().toCompletionStage());
            assertEquals(0, sink.clears);
            assertEquals(Map.of(
                    FilterFolderProps.ID.unwrap(), Set.of(3L),
                    FilterFolderProps.PARENT.unwrap(), Set.of(3L),
                    FilterFolderProps.CHILDREN.unwrap(), Set.of(1L, 2L),
                    ReadingMemberProps.FOLLOWING.unwrap(), Set.of(8L)), keys);

            // The owner can still commit after a listener fails. A later command must leave that marker intact.
            var fail = new AtomicBoolean(true);
            client.getTriggers(true).addEntityListener(FilterFolder.class, event -> {
                if (fail.getAndSet(false))
                    throw new IllegalStateException("listener");
            });
            tx = await(raw.begin().toCompletionStage());
            var error = assertThrows(ExecutionException.class, () -> await(client.withConnection(conn,
                    sql -> sql.createUpdate(folder).set(folder.name(), "one").where(folder.id().eq(1L)).execute())));
            assertEquals("listener", error.getCause().getMessage());
            await(client.withConnection(conn, sql -> sql.createUpdate(folder)
                    .set(folder.name(), "two").where(folder.id().eq(2L)).execute()));
            await(tx.commit().toCompletionStage());
            tx = await(raw.begin().toCompletionStage());
            assertEquals(2, await(operator.flush(conn)));
            await(tx.commit().toCompletionStage());
            assertEquals(1, sink.clears);

            tx = await(raw.begin().toCompletionStage());
            var cancelled = new AtomicBoolean();
            await(operator.recordChanges(conn, cancelled::get, collect -> {
                collect.accept(FilterFolderProps.ID.unwrap(), 1L);
                cancelled.set(true);
                return completedFuture(1);
            }));
            await(tx.commit().toCompletionStage());
            tx = await(raw.begin().toCompletionStage());
            assertEquals(1, await(operator.flush(conn)));
            await(tx.commit().toCompletionStage());
            assertEquals(2, sink.clears);
        } finally {
            await(raw.query("drop table if exists pg_temp.jr_filter_folder, pg_temp.jr_member_follow")
                    .execute().toCompletionStage());
            await(raw.close().toCompletionStage());
        }
    }
}
