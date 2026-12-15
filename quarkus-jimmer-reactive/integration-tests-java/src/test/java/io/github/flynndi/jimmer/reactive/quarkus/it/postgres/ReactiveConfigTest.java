package io.github.flynndi.jimmer.reactive.quarkus.it.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.meta.ForeignKeyStrategy;
import org.babyfish.jimmer.sql.runtime.IdOnlyTargetCheckingLevel;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jboss.logmanager.ExtLogRecord;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.quarkus.it.Book;
import io.github.flynndi.jimmer.reactive.quarkus.it.BookTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.BookTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;

@QuarkusTest
@TestProfile(ReactiveConfigTest.Overrides.class)
class ReactiveConfigTest extends BookTestSupport {

    public static class CustomDialect extends VertxPostgresDialect {
    }

    public static class Overrides implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.ofEntries(
                    Map.entry("quarkus.jimmer-reactive.max-join-fetch-depth", "0"),
                    Map.entry("quarkus.jimmer-reactive.default-batch-size", "7"),
                    Map.entry("quarkus.jimmer-reactive.default-list-batch-size", "2"),
                    Map.entry("quarkus.jimmer-reactive.in-list-padding-enabled", "true"),
                    Map.entry("quarkus.jimmer-reactive.expanded-in-list-padding-enabled", "true"),
                    Map.entry("quarkus.jimmer-reactive.constraint-violation-translatable", "false"),
                    Map.entry("quarkus.jimmer-reactive.show-sql", "true"),
                    Map.entry("quarkus.jimmer-reactive.pretty-sql", "true"),
                    Map.entry("quarkus.jimmer-reactive.inline-sql-variables", "true"),
                    Map.entry("quarkus.jimmer-reactive.executor-context-prefixes", ReactiveConfigTest.class.getName()),
                    Map.entry("quarkus.jimmer-reactive.dialect", CustomDialect.class.getName()),
                    Map.entry("quarkus.jimmer-reactive.default-schema", "app"),
                    Map.entry("quarkus.jimmer-reactive.default-reference-fetch-type", "JOIN_IF_NO_CACHE"),
                    Map.entry("quarkus.jimmer-reactive.default-enum-strategy", "ORDINAL"),
                    Map.entry("quarkus.jimmer-reactive.is-foreign-key-enabled-by-default", "false"),
                    Map.entry("quarkus.jimmer-reactive.offset-optimizing-threshold", "3"),
                    Map.entry("quarkus.jimmer-reactive.reverse-sort-optimization-enabled", "true"),
                    Map.entry("quarkus.jimmer-reactive.default-dissociation-action-checkable", "false"),
                    Map.entry("quarkus.jimmer-reactive.id-only-target-checking-level", "ALL"),
                    Map.entry("quarkus.jimmer-reactive.max-command-join-count", "0"),
                    Map.entry("quarkus.jimmer-reactive.dissociation-logical-delete-enabled", "true"),
                    Map.entry("quarkus.jimmer-reactive.target-transferable", "true"));
        }
    }

    @Test
    void appliesRuntimePropertiesToTheManagedClient() {
        var runtime = assertInstanceOf(ReactiveJSqlClientImplementor.class, client);
        assertEquals(0, runtime.getMaxJoinFetchDepth());
        assertEquals(7, runtime.getDefaultBatchSize());
        assertEquals(2, runtime.getDefaultListBatchSize());
        assertTrue(runtime.isInListPaddingEnabled());
        assertTrue(runtime.isExpandedInListPaddingEnabled());
        assertFalse(runtime.isConstraintViolationTranslatable());
        assertInstanceOf(CustomDialect.class, runtime.getDialect());
        assertEquals(ReferenceFetchType.JOIN_IF_NO_CACHE, runtime.getDefaultReferenceFetchType());
        assertEquals(ForeignKeyStrategy.FAKE, runtime.getMetadataStrategy().getForeignKeyStrategy());
        assertEquals(3, runtime.getOffsetOptimizingThreshold());
        assertTrue(runtime.isReverseSortOptimizationEnabled());
        assertFalse(runtime.isDefaultDissociationActionCheckable());
        assertEquals(IdOnlyTargetCheckingLevel.ALL, runtime.getIdOnlyTargetCheckingLevel());
        assertTrue(runtime.isTargetTransferable());
        assertEquals(0, runtime.getMaxCommandJoinCount());
        assertTrue(runtime.isDissociationLogicalDeleteEnabled());
    }

    @Test
    void logsFormattedSqlWithBindingsAndCallerAcrossPoolAcquisition() throws Exception {
        List<String> messages = new CopyOnWriteArrayList<>();
        var handler = new Handler() {
            public void publish(LogRecord record) {
                messages.add(ExtLogRecord.wrap(record).getFormattedMessage());
            }

            public void flush() {
            }

            public void close() {
            }
        };
        var logger = Logger.getLogger(ReactiveExecutor.class.getName());
        logger.addHandler(handler);
        try {
            var book = BookTable.$;
            assertEquals(1, await(client.createUpdate(book).set(book.name(), "Jimmer's book")
                    .where(book.id().eq(1L)).execute()));
            assertEquals("Jimmer's book", await(client.findById(Book.class, 1L)).name());
        } finally {
            logger.removeHandler(handler);
        }
        assertEquals(2, messages.size(), messages::toString);
        assertTrue(messages.getFirst().contains("Jimmer''s book"), messages::toString);
        for (var message : messages) {
            assertTrue(message.contains("\n"), message);
            assertTrue(message.contains("ReactiveConfigTest.logsFormattedSqlWithBindingsAndCallerAcrossPoolAcquisition"),
                    message);
        }
    }
}
