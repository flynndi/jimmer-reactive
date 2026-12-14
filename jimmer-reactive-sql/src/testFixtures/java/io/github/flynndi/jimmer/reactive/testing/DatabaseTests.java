package io.github.flynndi.jimmer.reactive.testing;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.event.AssociationEvent;
import org.babyfish.jimmer.sql.exception.DatabaseValidationException;
import org.babyfish.jimmer.sql.meta.DefaultDatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.model.DatabaseItem;
import org.babyfish.jimmer.sql.model.DatabaseItemDraft;
import org.babyfish.jimmer.sql.model.DatabaseItemFetcher;
import org.babyfish.jimmer.sql.model.DatabaseItemProps;
import org.babyfish.jimmer.sql.model.DatabaseItemTable;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveDatabaseValidator;

/** Driver suites supply the session, driver-specific executor and caller-controlled transactions. */
public interface DatabaseTests extends CacheLogTests {

    ReactiveJSqlClient.Builder itemBuilder();

    void assertDriverFailure(Throwable failure);

    @Test
    default void readsTheSameAptProjectionAndAssociationAcrossDrivers() throws Exception {
        withTables((builder, tables) -> {
            var client = builder.build();
            var time = LocalDateTime.of(2026, 12, 14, 11, 22, 33, 123456000);
            var amount = new BigDecimal("9007199254740993.125625");
            byte[] payload = { 0, 1, -1 };
            var parent = DatabaseItemDraft.$.produce(item(1, "图书 ?"), d -> d.setEnabled(true)
                    .setQuantity(Long.MAX_VALUE).setAmount(amount).setPayload(payload).setChangedAt(time));
            var child = DatabaseItemDraft.$.produce(child(), d -> d.setEnabled(false).setQuantity(Long.MIN_VALUE));
            insert(client, parent, child);

            var row = get(client.findById(DatabaseItem.class, 1L));
            assertEquals(parent.code(), row.code());
            assertTrue(row.enabled());
            assertEquals(Long.MAX_VALUE, row.quantity());
            assertEquals(0, amount.compareTo(row.amount()));
            assertArrayEquals(payload, row.payload());
            assertEquals(time, row.changedAt());
            var t = DatabaseItemTable.$;
            var fields = DatabaseItemFetcher.$.enabled().quantity().payload().amount().parent(DatabaseItemFetcher.$.code());
            var page = get(client.createQuery(t).orderBy(t.id()).select(t.fetch(fields)).fetchPage(1, 1));
            assertEquals(2L, page.getTotalRowCount());
            var second = page.getRows().getFirst();
            assertFalse(second.enabled());
            assertEquals(Long.MIN_VALUE, second.quantity());
            assertNull(second.payload());
            assertNull(second.amount());
            assertEquals(parent.code(), second.parent().code());
        });
    }

    @Test
    default void commitsUpsertsAndRollsBackAnUpdateAndDelete() throws Exception {
        withTables((builder, tables) -> {
            var client = builder.build();
            begin();
            for (var code : List.of("first", "changed", "changed")) {
                var result = get(client.save(item(1, code)));
                assertTrue(result.isAccepted());
                assertEquals(1, result.getAffectedRowCount(DatabaseItem.class));
                assertEquals(1L, result.getModifiedEntity().id());
                assertEquals(code, get(client.findById(DatabaseItem.class, 1L)).code());
            }
            commit();
            assertEquals("changed", get(client.findById(DatabaseItem.class, 1L)).code());

            begin();
            var t = DatabaseItemTable.$;
            assertEquals(1, get(client.createUpdate(t).set(t.code(), "updated").where(t.id().eq(1L)).execute()));
            assertEquals("updated", get(client.findById(DatabaseItem.class, 1L)).code());
            assertEquals(1, get(client.deleteById(DatabaseItem.class, 1L)).getAffectedRowCount(DatabaseItem.class));
            assertEquals(0, get(client.deleteById(DatabaseItem.class, 1L)).getTotalAffectedRowCount());
            assertNull(get(client.findById(DatabaseItem.class, 1L)));
            rollback();
            assertEquals("changed", get(client.findById(DatabaseItem.class, 1L)).code());
        });
    }

    @Test
    default void failedBatchDoesNotPersistTheSuccessfulPrefixAfterRollback() throws Exception {
        withTables((builder, tables) -> {
            var client = builder.build();
            begin();
            var batch = List.of(item(1, "first"), item(2, "first"), item(3, "last"));
            var failure = assertThrows(ExecutionException.class,
                    () -> get(client.saveEntitiesCommand(batch).setMode(INSERT_ONLY)
                            .setConstraintViolationTranslatable(false).execute()));
            assertDriverFailure(failure.getCause());
            if (tables.product != DatabaseProduct.POSTGRESQL) {
                var rows = get(session().select("select CODE from " + tables.items, List.of())).rows();
                assertEquals(1, rows.size());
                assertEquals("first", rows.getFirst().get(0));
            }
            rollback();
            assertTrue(get(session().select("select ID from " + tables.items, List.of())).rows().isEmpty());

            begin();
            var input = List.of(item(4, "fourth"), item(2, "second"));
            var saved = get(client.saveEntitiesCommand(input).setMode(INSERT_ONLY).execute());
            assertEquals(2, saved.getAffectedRowCount(DatabaseItem.class));
            assertEquals(List.of(4L, 2L), saved.getItems().stream().map(i -> i.getModifiedEntity().id()).toList());
            commit();
            var t = DatabaseItemTable.$;
            assertEquals(List.of("second", "fourth"), get(client.createQuery(t).orderBy(t.id()).select(t.code()).execute()));
        });
    }

    @Test
    default void cancellationDrainsTheCountWithoutStartingThePageQuery() throws Exception {
        withTables((builder, tables) -> {
            insert(builder.build(), item(1, "first"));
            var started = new CompletableFuture<Void>();
            var resume = new CompletableFuture<Void>();
            var released = new CompletableFuture<Void>();
            var calls = new AtomicInteger();
            var releases = new AtomicInteger();
            var manager = ReactiveConnectionManager.of(() -> completedFuture(session()), current -> {
                assertSame(session(), current);
                releases.incrementAndGet();
                released.complete(null);
                return completedFuture(null);
            });
            var client = itemBuilder().setDatabaseNamingStrategy(tables).setConnectionManager(manager)
                    .setExecutor((connection, sql, args) -> {
                        calls.incrementAndGet();
                        return connection.select(sql, args).thenCompose(rows -> {
                            started.complete(null);
                            return resume.thenApply(ignored -> rows);
                        });
                    }).build();
            var t = DatabaseItemTable.$;
            var page = client.createQuery(t).orderBy(t.id()).select(t.id()).fetchPage(0, 1).toCompletableFuture();
            try {
                get(started);
                assertTrue(page.cancel(false));
                assertEquals(0, releases.get());
            } finally {
                resume.complete(null);
            }
            get(released);
            assertEquals(1, calls.get());
            assertEquals(1, releases.get());
            assertEquals(1, get(session().select("select ID from " + tables.items, List.of())).rows().size());
        });
    }

    @Test
    default void distinguishesUniqueNotNullAndOrdinaryFailuresAndRecovers() throws Exception {
        withTables((builder, tables) -> {
            begin();
            String insert = "insert into " + tables.items + "(ID,CODE) values ";
            get(session().update(insert + "(1,'first')", List.of()));
            for (String values : List.of("(2,'first')", "(3,null)", "(4,MISSING_COLUMN)")) {
                var savepoint = get(session().createSavepoint());
                assertEquals(tables.product == DatabaseProduct.POSTGRESQL, savepoint != null);
                var failure = assertThrows(ExecutionException.class,
                        () -> get(session().update(insert + values, List.of()))).getCause();
                assertDriverFailure(failure);
                var unique = session().uniqueConstraintViolation(failure);
                assertEquals(tables.product == DatabaseProduct.POSTGRESQL && values.startsWith("(2,"), unique != null);
                if (savepoint != null) {
                    get(savepoint.rollback());
                    get(savepoint.release());
                }
                assertEquals(1, get(session().select("select ID from " + tables.items, List.of())).rows().size());
            }
            rollback();
            assertTrue(get(session().select("select ID from " + tables.items, List.of())).rows().isEmpty());
        });
    }

    @Test
    default void firesOnlyIdentifiableLinkEventsBeforeRollback() throws Exception {
        withTables((builder, tables) -> {
            var client = builder.build();
            insert(client, item(1, "parent"), item(3, "target"));
            var changes = new ArrayList<AssociationEvent>();
            var links = DatabaseItemProps.LINKS;
            client.getTriggers().addAssociationListener(links, changes::add);
            begin();
            var commands = client.getAssociations(links);
            switch (tables.product) {
                case POSTGRESQL, MYSQL, MARIADB -> {
                    assertEquals(1, get(commands.insert(1L, 3L)));
                    if (tables.product != DatabaseProduct.POSTGRESQL) {
                        // A DELETE by source alone would not identify the detached target on MySQL.
                        var error = assertThrows(ExecutionException.class,
                                () -> get(client.deleteById(DatabaseItem.class, 1L)));
                        assertInstanceOf(UnsupportedOperationException.class, error.getCause());
                        assertEquals(1, get(session().select("select * from " + tables.links, List.of())).rows().size());
                    }
                    assertEquals(1, get(commands.delete(1L, 3L)));
                    assertEquals(0, get(commands.delete(1L, 3L)));
                    assertEquals(List.of(new AssociationEvent(links.unwrap(), 1L, null, 3L, null),
                            new AssociationEvent(links.unwrap(), 1L, 3L, null, null)), changes);
                }
                default -> {
                    var error = assertThrows(ExecutionException.class, () -> get(commands.insert(1L, 3L)));
                    assertInstanceOf(UnsupportedOperationException.class, error.getCause());
                    assertTrue(changes.isEmpty());
                }
            }
            assertTrue(get(session().select("select * from " + tables.links, List.of())).rows().isEmpty());
            var beforeRollback = List.copyOf(changes);
            rollback();
            assertEquals(beforeRollback, changes);
        });
    }

    @Test
    default void cascadesChildrenAndLinksAndReportsDeletedIdsInOrder() throws Exception {
        withTables((builder, tables) -> {
            var client = builder.build();
            insert(client, item(1, "parent"), child(), item(3, "target"));
            var deleted = new ArrayList<Long>();
            client.getTriggers().addEntityListener(DatabaseItem.class, event -> deleted.add(event.getOldEntity().id()));
            var links = DatabaseItemProps.LINKS;
            begin();
            assertEquals(1, get(client.getAssociations(links).insert(1L, 3L)));
            var result = get(client.deleteById(DatabaseItem.class, 1L));
            assertEquals(2, result.getAffectedRowCount(DatabaseItem.class));
            assertEquals(1, result.getAffectedRowCount(links));
            assertEquals(List.of(2L, 1L), deleted);
            assertNull(get(client.findById(DatabaseItem.class, 2L)));
            assertTrue(get(session().select("select * from " + tables.links, List.of())).rows().isEmpty());
            rollback();
            assertEquals("child", get(client.findById(DatabaseItem.class, 2L)).code());
            assertEquals("parent", get(client.findById(DatabaseItem.class, 1L)).code());
            assertEquals(List.of(2L, 1L), deleted);
        });
    }

    @Test
    default void cacheLogFollowsTheBusinessInsertAcrossRollbackAndCommit() throws Exception {
        withTables((builder, tables) -> {
            var delivered = new AtomicInteger();
            var log = new ReactiveTransactionCacheOperator(tables.product, tables.items, null, 1, () -> {
                delivered.incrementAndGet();
                return completedFuture(null);
            }, null);
            var client = builder.setTransactionCacheOperator(log).build();
            begin();
            get(log.initialize(session()));
            commit();

            begin();
            insert(client, item(1, "discarded"));
            assertEquals("discarded", get(client.findById(DatabaseItem.class, 1L)).code());
            rollback();
            begin();
            assertNull(get(client.findById(DatabaseItem.class, 1L)));
            assertEquals(0, get(log.flush(session())));
            assertEquals(0, delivered.get());
            commit();

            begin();
            insert(client, item(1, "committed"));
            commit();
            begin();
            assertEquals("committed", get(client.findById(DatabaseItem.class, 1L)).code());
            assertEquals(1, get(log.flush(session())));
            assertEquals(0, get(log.flush(session())));
            assertEquals(1, delivered.get());
            commit();
        });
    }

    @Test
    default void evictsAnObjectOnlyAfterTheCallerCommits() throws Exception {
        withTables((builder, tables) -> {
            var writer = builder.build();
            insert(writer, item(1, "old"));
            var cache = new TestCache();
            var client = itemBuilder().setDatabaseNamingStrategy(tables).setCacheFactory(new ReactiveCacheFactory() {
                @Override
                public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
                    return cache;
                }
            }).build();
            assertEquals("old", get(client.findById(DatabaseItem.class, 1L)).code());
            var t = DatabaseItemTable.$;
            begin();
            get(writer.createUpdate(t).set(t.code(), "discarded").where(t.id().eq(1L)).execute());
            assertEquals("discarded", get(client.findById(DatabaseItem.class, 1L)).code());
            rollback();
            assertEquals("old", get(client.findById(DatabaseItem.class, 1L)).code());
            assertEquals(1, cache.writes);

            begin();
            get(writer.createUpdate(t).set(t.code(), "committed").where(t.id().eq(1L)).execute());
            commit();
            get(client.getCaches().invalidateKeys(ImmutableType.get(DatabaseItem.class), null, Set.of(1L), null));
            assertEquals("committed", get(client.findById(DatabaseItem.class, 1L)).code());
            assertEquals(2, cache.writes);
        });
    }

    @Test
    default void verifiesMappedColumnsAndKeysOnlyInTheRequestedSchema() throws Exception {
        withTables((builder, tables) -> {
            var client = builder.setForeignKeyEnabledByDefault(true).build();
            var missing = validationFailure(client);
            assertEquals(3, missing.getItems().size(), missing::getMessage);
            assertTrue(missing.getMessage().contains("Expected foreign key"), missing::getMessage);

            for (String column : List.of("PARENT_ID", "SOURCE_ID", "TARGET_ID")) {
                String table = column.equals("PARENT_ID") ? tables.items : tables.links;
                get(session().update("alter table " + table + " add foreign key (" + column + ") references " +
                        tables.items + "(ID)", List.of()));
            }
            get(ReactiveDatabaseValidator.validate(client, session()));
            String schema = switch (tables.product) {
                case POSTGRESQL, H2 -> "public";
                case SQL_SERVER -> "dbo";
                default -> "test";
            };
            var qualified = builder.setDatabaseSchemaStrategy(new DefaultDatabaseSchemaStrategy(schema)).build();
            get(ReactiveDatabaseValidator.validate(qualified, session()));
            var wrong = builder.setDatabaseSchemaStrategy(new DefaultDatabaseSchemaStrategy(tables.items)).build();
            var failure = validationFailure(wrong);
            assertTrue(failure.getMessage().contains("Missing table"), failure::getMessage);
            assertTrue(failure.getMessage().contains("Missing middle table"), failure::getMessage);
        });
    }

    private DatabaseValidationException validationFailure(ReactiveJSqlClient client) {
        var error = assertThrows(ExecutionException.class, () -> get(ReactiveDatabaseValidator.validate(client, session())));
        return assertInstanceOf(DatabaseValidationException.class, error.getCause());
    }

    private static DatabaseItem item(long id, String code) {
        return DatabaseItemDraft.$.produce(d -> d.setId(id).setCode(code));
    }

    private static DatabaseItem child() {
        return DatabaseItemDraft.$.produce(item(2, "child"), d -> d.applyParent(p -> p.setId(1)));
    }

    private static void insert(ReactiveJSqlClient client, DatabaseItem... items) throws Exception {
        for (var item : items)
            assertEquals(1,
                    get(client.saveCommand(item).setMode(INSERT_ONLY).execute()).getAffectedRowCount(DatabaseItem.class));
    }

    private void withTables(Check check) throws Exception {
        var tables = new DatabaseTables(DatabaseProduct.fromName(session().databaseProductName()));
        try (var items = table(tables.createItems(), tables.drop(tables.items));
                var links = table(tables.createLinks(), tables.drop(tables.links))) {
            try {
                check.run(itemBuilder().setDatabaseNamingStrategy(tables), tables);
            } finally {
                if (session().isTransactionActive())
                    rollback();
            }
        }
    }

    private AutoCloseable table(String create, String drop) throws Exception {
        get(session().update(create, List.of()));
        return () -> get(session().update(drop, List.of()));
    }

    private static <T> T get(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(15, TimeUnit.SECONDS);
    }

    interface Check {
        void run(ReactiveJSqlClient.Builder builder, DatabaseTables tables) throws Exception;
    }
}
