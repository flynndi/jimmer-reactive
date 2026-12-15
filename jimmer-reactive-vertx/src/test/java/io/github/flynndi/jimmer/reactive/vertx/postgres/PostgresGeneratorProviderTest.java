package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.meta.ModelException;
import org.babyfish.jimmer.sql.meta.LogicalDeletedValueGenerator;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.babyfish.jimmer.sql.model.provider.*;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.di.ReactiveLogicalDeletedValueGeneratorProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;

class PostgresGeneratorProviderTest extends PostgresSaveSupport {

    @Test
    void entityAndGlobalOverridesAreScopedToEachBuiltClient() throws Exception {
        await(observer.query("create table generated_node(id bigint primary key, name text unique, label text, " +
                "parent_id bigint references generated_node)").execute());
        var builder = clientBuilder(false, GeneratedNode.class).setIdGenerator(new GeneratedNode.NodeIds(100));
        var global = builder.build();
        var specific = builder.setIdGenerator(GeneratedNode.class, new GeneratedNode.NodeIds(200)).build();

        var explicit = GeneratedNodeDraft.$.produce(d -> d.setId(42L).setName("explicit"));
        assertEquals(42L, await(specific.save(explicit, INSERT_ONLY, APPEND)).getModifiedEntity().id());
        for (long id : List.of(100L, 200L, 101L, 201L)) {
            var client = id < 200 ? global : specific;
            var node = GeneratedNodeDraft.$.produce(d -> d.setName("node-" + id));
            assertEquals(id, await(client.save(node, INSERT_ONLY, APPEND)).getModifiedEntity().id());
        }
        var ids = await(observer.query("select id from generated_node order by id").execute());
        assertEquals(List.of(42L, 100L, 101L, 200L, 201L), ids.stream().map(row -> row.getLong(0)).toList());
    }

    @Test
    void classProviderSuppliesIdsToParentAndChildrenWithoutChangingKeyMatching() throws Exception {
        await(observer.query("create table generated_node(id bigint primary key, name text unique, label text, " +
                "parent_id bigint references generated_node)").execute());
        var lookups = new AtomicInteger();
        var client = clientBuilder(false, GeneratedNode.class)
                .setUserIdGeneratorProvider(new ReactiveUserIdGeneratorProvider() {
                    @Override
                    public UserIdGenerator<?> get(Class<? extends UserIdGenerator<?>> type, ReactiveJSqlClient client) {
                        assertEquals(GeneratedNode.NodeIds.class, type);
                        lookups.incrementAndGet();
                        return new GeneratedNode.NodeIds(100);
                    }
                }).build();
        var tree = GeneratedNodeDraft.$.produce(d -> d.setName("root").addIntoChildren(c -> c.setName("branch")));
        var saved = await(client.save(tree, INSERT_ONLY, APPEND)).getModifiedEntity();
        assertFalse(ImmutableObjects.isLoaded(tree, GeneratedNodeProps.ID));
        assertEquals(saved.id(), saved.children().getFirst().parent().id());
        assertNotEquals(saved.id(), saved.children().getFirst().id());
        var changed = GeneratedNodeDraft.$.produce(d -> d.setName("root").setLabel("updated"));
        assertEquals(saved.id(), await(client.save(changed)).getModifiedEntity().id());
        var row = await(observer.query("select id, label from generated_node where name='root'").execute()).iterator().next();
        assertEquals(saved.id(), row.getLong(0).longValue());
        assertEquals("updated", row.getString(1));
        assertEquals(1, lookups.get());
    }

    static class ItemIds implements UserIdGenerator<UUID> {
        @Override
        public UUID generate(Class<?> type) {
            return UUID.randomUUID();
        }
    }

    @Test
    void namedGeneratorHandlesBatchIdsAndReturnsTheExistingUuidOnConflict() throws Exception {
        await(observer.query("create table generated_uuid_item(id uuid primary key, code text unique, value text)").execute());
        var client = clientBuilder(false, GeneratedUuidItem.class)
                .setUserIdGeneratorProvider(new ReactiveUserIdGeneratorProvider() {
                    @Override
                    public UserIdGenerator<?> get(String ref, ReactiveJSqlClient client) {
                        assertEquals("itemIds", ref);
                        return new ItemIds();
                    }
                }).build();
        var apple = GeneratedUuidItemDraft.$.produce(d -> d.setCode("apple").setValue("red"));
        var pear = GeneratedUuidItemDraft.$.produce(d -> d.setCode("pear").setValue("green"));
        var batch = await(client.saveEntitiesCommand(List.of(apple, pear)).setMode(INSERT_ONLY).execute()).getItems();
        var id = batch.getFirst().getModifiedEntity().id();
        assertNotEquals(id, batch.getLast().getModifiedEntity().id());
        var changed = GeneratedUuidItemDraft.$.produce(apple, d -> d.setValue("green"));
        assertEquals(id, await(client.save(changed)).getModifiedEntity().id());
        assertEquals("green", await(client.findById(GeneratedUuidItem.class, id)).value());

        var noProvider = clientBuilder(false, GeneratedUuidItem.class).build();
        var failure = assertThrows(CompletionException.class, () -> noProvider.save(apple).toCompletableFuture().join());
        assertTrue(assertInstanceOf(ModelException.class, failure.getCause()).getMessage().contains("itemIds"));
    }

    static class DeletionStamp implements LogicalDeletedValueGenerator<Long> {
        @Override
        public Long generate() {
            return 129L;
        }
    }

    @Test
    void namedLogicalDeleteGeneratorWritesTheConfiguredStamp() throws Exception {
        await(observer.query("create table archivable_item(id bigint primary key, deleted bigint not null)").execute());
        await(observer.query("insert into archivable_item values (1,0),(2,0)").execute());
        var client = clientBuilder(false, ArchivableItem.class)
                .setLogicalDeletedValueGeneratorProvider(new ReactiveLogicalDeletedValueGeneratorProvider() {
                    @Override
                    public LogicalDeletedValueGenerator<?> get(String ref, ReactiveJSqlClient client) {
                        assertEquals("deletionStamp", ref);
                        return new DeletionStamp();
                    }
                }).build();
        var table = ArchivableItemTable.$;
        assertEquals(1, await(client.createDelete(table).where(table.id().eq(2L)).execute()));
        assertEquals(0, await(client.createDelete(table).where(table.id().eq(2L)).execute()));
        assertNotNull(await(client.findById(ArchivableItem.class, 1L)));
        assertEquals(1, await(client.deleteById(ArchivableItem.class, 1L)).getAffectedRowCount(ArchivableItem.class));
        assertNull(await(client.findById(ArchivableItem.class, 1L)));
        var rows = await(observer.query("select deleted from archivable_item order by id").execute());
        assertEquals(List.of(129L, 129L), rows.stream().map(row -> row.getLong(0)).toList());
    }
}
