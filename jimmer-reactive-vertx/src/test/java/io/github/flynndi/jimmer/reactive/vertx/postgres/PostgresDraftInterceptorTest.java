package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.REPLACE;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPSERT;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.meta.TypedProp;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.Store;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreDraft;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreProps;
import io.github.flynndi.jimmer.reactive.vertx.model.save.VersionedItem;
import io.github.flynndi.jimmer.reactive.vertx.model.save.VersionedItemDraft;

class PostgresDraftInterceptorTest extends PostgresSaveSupport {

    private final List<List<Long>> batches = new ArrayList<>();

    private final DraftInterceptor<Store, StoreDraft> audit = new DraftInterceptor<>() {
        @Override
        public Collection<TypedProp<Store, ?>> dependencies() {
            return List.of(StoreProps.WEBSITE);
        }

        @Override
        public void beforeSaveAll(Collection<Item<Store, StoreDraft>> items) {
            batches.add(items.stream().map(it -> it.getDraft().id()).toList());
            for (var item : items) {
                var old = item.getOriginal();
                if (old != null) {
                    assertEquals(item.getDraft().id(), old.id());
                    assertFalse(ImmutableObjects.isLoaded(old, StoreProps.NAME));
                }
                item.getDraft().setWebsite(old != null ? old.website() + "-updated" : "new");
            }
        }
    };

    @BeforeEach
    void seed() throws Exception {
        await(observer.query("insert into store(name, website) values ('a', 'first'), ('b', 'second')").execute());
    }

    private Store input(long id) {
        return StoreDraft.$.produce(d -> d.setId(id).setName("store-" + id));
    }

    @Test
    void readsOnlyIdAndDependenciesOnceForTwoUpdatesAndAnInsert() throws Exception {
        var client = clientBuilder(false).addDraftInterceptor(audit).build();
        var inputs = List.of(input(102), input(103), input(101));
        var result = await(client.saveEntities(inputs, UPSERT, REPLACE));
        assertEquals(List.of(List.of(102L, 103L, 101L)), batches);
        assertEquals(1, statements.stream().filter(s -> s.startsWith("select ")).count(), statements::toString);
        assertTrue(statements.getFirst().startsWith("select tb_1_.ID, tb_1_.WEBSITE from STORE"), statements::toString);
        assertEquals(List.of("second-updated", "new", "first-updated"),
                result.getItems().stream().map(i -> i.getModifiedEntity().website()).toList());
        for (int i = 0; i < inputs.size(); i++) {
            assertSame(inputs.get(i), result.getItems().get(i).getOriginalEntity());
            assertFalse(ImmutableObjects.isLoaded(inputs.get(i), StoreProps.WEBSITE));
        }
        var rows = await(observer.query("select website from store order by id").execute());
        assertEquals(List.of("first-updated", "second-updated", "new"), rows.stream().map(row -> row.getString(0)).toList());
    }

    @Test
    void updateOnlySkipsMissingRowsAndRetainsInputPositionsAcrossBatches() throws Exception {
        var client = clientBuilder(false).setDefaultBatchSize(2).addDraftInterceptors(List.of(audit)).build();
        var inputs = List.of(input(102), input(404), input(101));
        var result = await(client.saveEntities(inputs, UPDATE_ONLY, REPLACE));
        assertEquals(List.of(List.of(102L), List.of(101L)), batches);
        assertEquals(2, statements.stream().filter(s -> s.startsWith("select ")).count(), statements::toString);
        assertEquals(List.of(102L, 404L, 101L), result.getItems().stream().map(i -> i.getModifiedEntity().id()).toList());
        assertFalse(result.getItems().get(1).isAccepted());
        assertSame(inputs.get(1), result.getItems().get(1).getModifiedEntity());
        assertEquals(2, result.getAffectedRowCount(Store.class));
    }

    @Test
    void initializesVersionAndProtectsAnIdentityInsertsKey() throws Exception {
        await(observer.query("create table versioned_item(id bigint generated always as identity primary key, " +
                "sku text unique, description text, version int not null)").execute());
        var client = clientBuilder(false, VersionedItem.class)
                .addDraftInterceptor(new DraftInterceptor<VersionedItem, VersionedItemDraft>() {
                    @Override
                    public void beforeSave(VersionedItemDraft draft, VersionedItem original) {
                        assertNull(original);
                        assertEquals(0, draft.version());
                        if (draft.sku().equals("bad"))
                            draft.setSku("changed");
                    }
                }).build();
        var input = VersionedItemDraft.$.produce(d -> d.setSku("good"));
        assertEquals(0, await(client.save(input, INSERT_ONLY, REPLACE)).getModifiedEntity().version());
        var bad = VersionedItemDraft.$.produce(d -> d.setSku("bad"));
        var failure = assertThrows(ExecutionException.class, () -> await(client.save(bad, INSERT_ONLY, REPLACE)));
        assertInstanceOf(SaveException.IllegalIdGenerator.class, failure.getCause());
        assertEquals(1, statements.size());
    }

    @Test
    void rejectsAChangedIdBeforeAnyRowIsWritten() throws Exception {
        var client = clientBuilder(false).addDraftInterceptors(new DraftInterceptor<Store, StoreDraft>() {
            @Override
            public void beforeSave(StoreDraft draft, Store original) {
                if (draft.id() == 102L)
                    draft.setId(999L);
            }
        }).build();
        var failure = assertThrows(ExecutionException.class,
                () -> await(client.saveEntities(List.of(input(101), input(102)), UPDATE_ONLY, REPLACE)));
        assertInstanceOf(SaveException.IllegalIdGenerator.class, failure.getCause());
        var rows = await(observer.query("select name from store order by id").execute());
        assertEquals(List.of("a", "b"), rows.stream().map(row -> row.getString(0)).toList());
    }

    @Test
    void resolvesTheDraftAfterThePendingReadAndBeforeIssuingTheWrite() throws Exception {
        var draft = new AtomicReference<DraftSpi>();
        var read = new CompletableFuture<ReactiveResultSet>();
        var resume = new CompletableFuture<ReactiveResultSet>();
        var connection = new VertxReactiveConnection(observer);
        var client = clientBuilder(false).setExecutor(new ReactiveExecutor() {
            @Override
            public CompletionStage<ReactiveResultSet> select(ReactiveConnection c, String sql, List<Object> args) {
                assertSame(connection, c);
                assertThrows(IllegalStateException.class, Internal::currentDraftContext);
                ReactiveExecutor.DEFAULT.select(c, sql, args).whenComplete((rows, failure) -> {
                    if (failure == null)
                        read.complete(rows);
                    else
                        read.completeExceptionally(failure);
                });
                return resume;
            }

            @Override
            public CompletionStage<Integer> update(ReactiveConnection c, String sql, List<Object> args) {
                assertSame(connection, c);
                assertThrows(IllegalStateException.class, Internal::currentDraftContext);
                assertTrue(draft.get().__isResolved());
                return ReactiveExecutor.super.update(c, sql, args);
            }
        }).addDraftInterceptor(new DraftInterceptor<Store, StoreDraft>() {
            @Override
            public void beforeSave(StoreDraft row, Store original) {
                assertSame(Internal.currentDraftContext(), ((DraftSpi) row).__draftContext());
                draft.set((DraftSpi) row);
                row.setWebsite("after-read");
            }
        }).build();
        var save = client.withConnection(connection, bound -> bound.save(input(101), UPDATE_ONLY, REPLACE));
        var rows = await(read);
        assertNull(draft.get());
        assertFalse(save.toCompletableFuture().isDone());
        resume.complete(rows);
        assertEquals("after-read", await(save).getModifiedEntity().website());
        assertTrue(draft.get().__isResolved());
        assertThrows(IllegalStateException.class, Internal::currentDraftContext);
    }
}
