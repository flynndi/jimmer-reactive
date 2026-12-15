package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPSERT;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;
import io.vertx.core.Future;

class PostgresKeyInterceptorTest extends PostgresSaveSupport {

    private final AtomicInteger generated = new AtomicInteger(100);
    private final List<String> calls = new ArrayList<>();

    @BeforeEach
    void seed() throws Exception {
        await(observer.query("""
                create table generated_node(id bigint primary key, name text unique, label text, parent_id bigint);
                insert into generated_node(id, name) values (7, 'existing')
                """).execute());
    }

    private ReactiveJSqlClient.Builder builder() {
        return clientBuilder(false, GeneratedNode.class)
                .setUserIdGeneratorProvider(new ReactiveUserIdGeneratorProvider() {
                    @Override
                    public UserIdGenerator<?> get(Class<? extends UserIdGenerator<?>> type, ReactiveJSqlClient client) {
                        return ignored -> (long) generated.incrementAndGet();
                    }
                })
                .addDraftInterceptor(new DraftInterceptor<GeneratedNode, GeneratedNodeDraft>() {
                    @Override
                    public void beforeSave(GeneratedNodeDraft draft, GeneratedNode original) {
                        var action = original == null ? "insert" : "update";
                        if (original != null)
                            assertEquals(original.name(), draft.name());
                        calls.add(action + "-" + draft.id());
                        draft.setLabel(action);
                    }
                });
    }

    @Test
    void resolvesKeysBeforeGeneratingIdsOrChoosingTheWrite() throws Exception {
        var client = builder().build();
        var existing = GeneratedNodeDraft.$.produce(d -> d.setName("existing"));
        var created = GeneratedNodeDraft.$.produce(d -> d.setName("created"));
        var result = await(client.saveEntities(List.of(existing, created), UPSERT, APPEND));
        assertEquals(List.of("update-7", "insert-101"), calls);
        assertEquals(101, generated.get());
        assertEquals(7L, result.getItems().getFirst().getModifiedEntity().id());
        assertEquals(101L, result.getItems().getLast().getModifiedEntity().id());
        assertFalse(ImmutableObjects.isLoaded(existing, GeneratedNodeProps.ID));
        assertEquals(1, statements.stream().filter(sql -> sql.startsWith("select ")).count(), statements::toString);
        assertTrue(statements.stream().noneMatch(sql -> sql.contains("on conflict")), statements::toString);
        var rows = await(observer.query("select label from generated_node order by id").execute());
        assertEquals(List.of("update", "insert"), rows.stream().map(row -> row.getString(0)).toList());
    }

    @Test
    void reusesOneResolvedDraftForRepeatedInputIdentity() throws Exception {
        var existing = GeneratedNodeDraft.$.produce(d -> d.setName("existing"));
        var items = await(builder().build().saveEntities(List.of(existing, existing), UPSERT, APPEND)).getItems();
        assertEquals(List.of("update-7"), calls);
        assertEquals(2, items.size());
        for (var item : items) {
            assertSame(existing, item.getOriginalEntity());
            assertEquals(7L, item.getModifiedEntity().id());
        }
    }

    @Test
    void rejectsAChangedMatchingKeyBeforeWriting() throws Exception {
        var client = builder().addDraftInterceptor(new DraftInterceptor<GeneratedNode, GeneratedNodeDraft>() {
            @Override
            public void beforeSave(GeneratedNodeDraft draft, GeneratedNode original) {
                draft.setName("different");
            }
        }).build();
        var existing = GeneratedNodeDraft.$.produce(d -> d.setName("existing"));
        var failure = assertThrows(ExecutionException.class, () -> await(client.save(existing)));
        assertInstanceOf(SaveException.IllegalIdGenerator.class, failure.getCause());
        assertEquals(1, statements.size());
        assertEquals(100, generated.get());
    }

    @Test
    void concurrentInsertGoesThroughDiagnosisWithoutReplayingTheCallback() throws Exception {
        var client = builder().setExecutor((connection, sql, args) -> {
            if (sql.startsWith("insert into GENERATED_NODE")) {
                return observer.query("insert into generated_node(id, name) values (8, 'race')").execute()
                        .toCompletionStage().thenCompose(ignored -> ReactiveExecutor.DEFAULT.select(connection, sql, args));
            }
            return ReactiveExecutor.DEFAULT.select(connection, sql, args);
        }).build();
        var input = GeneratedNodeDraft.$.produce(d -> d.setName("race"));
        var work = pool.withTransaction(raw -> Future.fromCompletionStage(client.withConnection(
                new VertxReactiveConnection(raw), bound -> bound.save(input))));
        var failure = assertThrows(ExecutionException.class, () -> await(work));
        var conflict = assertInstanceOf(SaveException.NotUnique.class, failure.getCause());
        assertTrue(conflict.isMatched(GeneratedNodeProps.NAME));
        assertEquals(List.of("insert-101"), calls);
        assertEquals(101, generated.get());
    }
}
