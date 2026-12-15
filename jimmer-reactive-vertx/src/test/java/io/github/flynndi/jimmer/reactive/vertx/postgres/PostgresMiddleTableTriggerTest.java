package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.event.AssociationEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.ld.Category;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.ld.CategoryProps;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.ld.Post;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.ld.PostProps;

class PostgresMiddleTableTriggerTest extends PostgresSaveSupport {

    private final List<AssociationEvent> changes = new ArrayList<>();
    private ReactiveJSqlClient client;

    @BeforeEach
    void createLinks() throws Exception {
        await(observer.query("""
                create table post_2(id bigint primary key, name text, deleted_uuid uuid);
                create table post_2_category_2_mapping(
                    post_id bigint references post_2, category_id bigint, deleted_uuid uuid,
                    primary key(post_id, category_id, deleted_uuid)
                );
                insert into post_2 values (1, 'first', '00000000-0000-0000-0000-000000000000');
                insert into post_2_category_2_mapping values
                  (1, 7, '00000000-0000-0000-0000-000000000001'),
                  (1, 7, '00000000-0000-0000-0000-000000000000'),
                  (1, 8, '00000000-0000-0000-0000-000000000002')
                """).execute());
        client = clientBuilder(false, Post.class, Category.class).build();
        client.getTriggers().addAssociationListener(PostProps.CATEGORIES, changes::add);
        client.getTriggers().addAssociationListener(CategoryProps.POSTS, changes::add);
    }

    private void assertChanges(long... targets) {
        // Positive IDs are attachments, negative IDs are detachments. Check both ends in delivery order.
        var expected = new ArrayList<AssociationEvent>();
        for (long value : targets) {
            long category = Math.abs(value);
            expected.add(new AssociationEvent(PostProps.CATEGORIES.unwrap(), 1L,
                    value < 0 ? category : null, value > 0 ? category : null, null));
            expected.add(new AssociationEvent(CategoryProps.POSTS.unwrap(), category,
                    value < 0 ? 1L : null, value > 0 ? 1L : null, null));
        }
        assertEquals(expected, changes);
        changes.clear();
    }

    @Test
    void onlyChangedPairsNotifyBothSidesAcrossConflictsReplacementAndDuplicateInputs() throws Exception {
        var error = assertThrows(ExecutionException.class,
                () -> await(client.getAssociations(PostProps.CATEGORIES).insert(1L, 8L)));
        assertInstanceOf(IllegalStateException.class, error.getCause());
        assertEquals(0,
                this.<Integer> transaction(client, sql -> sql.getAssociations(PostProps.CATEGORIES).insertIfAbsent(1L, 7L)));
        assertChanges();
        assertEquals(1,
                this.<Integer> transaction(client, sql -> sql.getAssociations(CategoryProps.POSTS).insertIfAbsent(8L, 1L)));
        assertChanges(8);
        assertEquals(2, this.<Integer> transaction(client, sql -> sql.getAssociations(PostProps.CATEGORIES)
                .replaceAll(List.of(1L), List.of(7L, 9L, 9L))));
        assertChanges(-8, 9);
        assertEquals(1, this.<Integer> transaction(client, sql -> sql.getAssociations(PostProps.CATEGORIES)
                .reverse().deleteAll(List.of(9L, 9L), List.of(1L))));
        assertChanges(-9);
        assertEquals(0, this.<Integer> transaction(client, sql -> sql.getAssociations(PostProps.CATEGORIES).delete(1L, 9L)));
        assertChanges();
    }

    @Test
    void deletingAnEndpointPhysicallyCountsHistoryButNotifiesOnlyTheLivePair() throws Exception {
        var result = transaction(client, sql -> sql.deleteById(Post.class, 1L, DeleteMode.PHYSICAL));
        assertEquals(3, result.getAffectedRowCount(PostProps.CATEGORIES));
        assertChanges(-7);
        assertEquals(0, await(observer.query("select * from post_2_category_2_mapping").execute()).size());
    }

    @Test
    void purgingAnArchivedEndpointDoesNotDetachItsLinksAgain() throws Exception {
        var archived = transaction(client, sql -> sql.deleteById(Post.class, 1L));
        assertEquals(1, archived.getAffectedRowCount(PostProps.CATEGORIES));
        assertChanges(-7);
        var purged = transaction(client, sql -> sql.deleteById(Post.class, 1L, DeleteMode.PHYSICAL));
        assertEquals(3, purged.getAffectedRowCount(PostProps.CATEGORIES));
        assertChanges();
    }

    @Test
    void aListenerFailureRollsBackTheCallerTransactionAfterDetachingTheOldPair() throws Exception {
        var failure = new IllegalStateException("stop replacement");
        client.getTriggers().addAssociationListener(PostProps.CATEGORIES, event -> {
            throw failure;
        });
        var error = assertThrows(ExecutionException.class,
                () -> transaction(client, sql -> sql.getAssociations(PostProps.CATEGORIES).replace(1L, 9L)));
        assertSame(failure, error.getCause());
        assertChanges(-7);
        var live = await(observer.query("""
                select category_id from post_2_category_2_mapping
                where deleted_uuid = '00000000-0000-0000-0000-000000000000'
                """).execute());
        assertEquals(List.of(7L), live.stream().map(row -> row.getLong(0)).toList());
    }
}
