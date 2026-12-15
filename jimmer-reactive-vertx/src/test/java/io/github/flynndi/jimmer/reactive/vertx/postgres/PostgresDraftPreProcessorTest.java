package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.meta.KeyMatcher;
import org.babyfish.jimmer.sql.DraftPreProcessor;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;

class PostgresDraftPreProcessorTest extends PostgresSaveSupport {

    private final List<String> processed = new ArrayList<>();
    private final DraftPreProcessor<StoreDraft> audit = new DraftPreProcessor<>() {
        @Override
        public void beforeSave(StoreDraft draft) {
            processed.add(draft.name());
            if (!ImmutableObjects.isLoaded(draft, StoreProps.WEBSITE)) {
                draft.setWebsite("by-processor");
            }
        }
    };

    @Test
    void suppliesOnlyUnloadedValuesBeforePlanningWithoutReadingTheRow() throws Exception {
        var bindings = new ArrayList<List<Object>>();
        var client = clientBuilder(false).addDraftPreProcessor(audit)
                .setExecutor((connection, sql, args) -> {
                    statements.add(sql);
                    bindings.add(args.stream().map(DbLiteral::unwrap).toList());
                    return ReactiveExecutor.DEFAULT.select(connection, sql, args);
                }).build();
        var omitted = StoreDraft.$.produce(d -> d.setName("first"));
        var explicit = StoreDraft.$.produce(d -> d.setName("second").setWebsite(null));

        var first = await(client.save(omitted, INSERT_ONLY, APPEND));
        var second = await(client.save(explicit, INSERT_ONLY, APPEND));
        assertSame(omitted, first.getOriginalEntity());
        assertFalse(ImmutableObjects.isLoaded(omitted, StoreProps.WEBSITE));
        assertEquals("by-processor", first.getModifiedEntity().website());
        assertNull(second.getModifiedEntity().website());
        assertEquals(List.of("first", "second"), processed);
        assertEquals(2, statements.size());
        assertTrue(statements.stream().allMatch(sql -> sql.startsWith("insert into STORE(NAME, WEBSITE)")),
                statements::toString);
        assertEquals(List.of("first", "by-processor"), bindings.getFirst());
        assertNull(bindings.getLast().get(1));
    }

    @Test
    void processesEachObjectOnceBeforeGroupingByShape() throws Exception {
        var sizes = new ArrayList<Integer>();
        var client = clientBuilder(false).addDraftPreProcessors(List.of(audit))
                .setExecutor(new ReactiveExecutor() {
                    @Override
                    public CompletionStage<ReactiveResultSet> select(ReactiveConnection c, String sql, List<Object> args) {
                        throw new AssertionError(sql);
                    }

                    @Override
                    public CompletionStage<List<ReactiveResultSet>> selectBatch(
                            ReactiveConnection c, String sql, List<List<Object>> rows) {
                        sizes.add(rows.size());
                        return ReactiveExecutor.super.selectBatch(c, sql, rows);
                    }
                }).build();
        var shared = StoreDraft.$.produce(d -> d.setName("shared"));
        var explicit = StoreDraft.$.produce(d -> d.setName("explicit").setWebsite("manual"));
        var items = await(client.saveEntities(List.of(shared, explicit, shared), INSERT_ONLY, APPEND)).getItems();
        assertEquals(List.of(3), sizes);
        assertEquals(List.of("shared", "explicit"), processed);
        assertSame(shared, items.getFirst().getOriginalEntity());
        assertSame(shared, items.getLast().getOriginalEntity());
        assertEquals(List.of("by-processor", "manual", "by-processor"),
                items.stream().map(item -> item.getModifiedEntity().website()).toList());
        assertFalse(ImmutableObjects.isLoaded(shared, StoreProps.WEBSITE));
    }

    @Test
    void processesNewParentsAndChildrenButLeavesShortReferencesAlone() throws Exception {
        await(observer.query("create table generated_node(id bigint primary key, name text unique, label text, " +
                "parent_id bigint references generated_node)").execute());
        var client = clientBuilder(false, GeneratedNode.class)
                .setUserIdGeneratorProvider(new ReactiveUserIdGeneratorProvider() {
                    @Override
                    public UserIdGenerator<?> get(Class<? extends UserIdGenerator<?>> type, ReactiveJSqlClient client) {
                        return new GeneratedNode.NodeIds(100);
                    }
                })
                .addDraftPreProcessor(new DraftPreProcessor<GeneratedNodeDraft>() {
                    @Override
                    public boolean ignoreIdOnly() {
                        return true;
                    }

                    @Override
                    public boolean ignoreKeyOnly(KeyMatcher.Group group) {
                        return true;
                    }

                    @Override
                    public void beforeSave(GeneratedNodeDraft draft) {
                        processed.add(draft.name());
                        draft.setLabel("processed");
                    }
                }).build();
        // A key-only node is a write by default, including in an APPEND graph.
        var tree = GeneratedNodeDraft.$.produce(d -> d.setName("root").addIntoChildren(c -> c.setName("branch")));
        var root = await(client.save(tree, INSERT_ONLY, APPEND)).getModifiedEntity();
        assertEquals("processed", root.children().getFirst().label());
        assertFalse(ImmutableObjects.isLoaded(tree.children().getFirst(), GeneratedNodeProps.LABEL));

        var leaf = GeneratedNodeDraft.$.produce(d -> d.setName("leaf").applyParent(p -> p.setName("parent")));
        var saved = await(client.save(leaf, INSERT_ONLY, APPEND)).getModifiedEntity();
        assertEquals("processed", saved.parent().label());
        var linked = GeneratedNodeDraft.$.produce(d -> d.setName("linked").applyParent(p -> p.setId(root.id())));
        var shortRef = await(client.save(linked, INSERT_ONLY, APPEND)).getModifiedEntity().parent();
        assertTrue(ImmutableObjects.isIdOnly(shortRef));
        assertEquals(List.of("branch", "leaf", "linked", "parent", "root"), processed.stream().sorted().toList());
        assertEquals(5, statements.size());
    }
}
