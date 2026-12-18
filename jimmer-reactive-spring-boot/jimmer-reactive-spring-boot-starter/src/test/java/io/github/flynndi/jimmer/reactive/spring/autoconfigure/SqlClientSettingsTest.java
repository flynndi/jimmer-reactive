package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import static io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport.application;
import static io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport.runtime;
import static org.junit.jupiter.api.Assertions.*;

import org.babyfish.jimmer.sql.event.TriggerType;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.meta.ForeignKeyStrategy;
import org.babyfish.jimmer.sql.runtime.IdOnlyTargetCheckingLevel;
import org.junit.jupiter.api.Test;

class SqlClientSettingsTest {

    @Test
    void usesCoreDefaults() {
        try (var ctx = application(c -> {
        })) {
            var client = runtime(ctx);
            assertEquals(ForeignKeyStrategy.REAL, client.getMetadataStrategy().getForeignKeyStrategy());
            assertEquals(ReferenceFetchType.SELECT, client.getDefaultReferenceFetchType());
            assertEquals(128, client.getDefaultBatchSize());
            assertEquals(16, client.getDefaultListBatchSize());
            assertEquals(3, client.getMaxJoinFetchDepth());
            assertFalse(client.isInListPaddingEnabled());
            assertFalse(client.isExpandedInListPaddingEnabled());
            assertEquals(Integer.MAX_VALUE, client.getOffsetOptimizingThreshold());
            assertFalse(client.isReverseSortOptimizationEnabled());
            assertTrue(client.isConstraintViolationTranslatable());
            assertFalse(client.isMutationTransactionRequired());
            assertEquals(IdOnlyTargetCheckingLevel.NONE, client.getIdOnlyTargetCheckingLevel());
            assertTrue(client.isDefaultDissociationActionCheckable());
            assertFalse(client.isTargetTransferable());
            assertFalse(client.isDissociationLogicalDeleteEnabled());
            assertEquals(2, client.getMaxCommandJoinCount());
            assertFalse(client.isDefaultTypeChangeAllowed());
            assertTrue(client.isDefaultSaveReturningEnabled());
            assertFalse(client.isDefaultSaveResultReadsAllProperties());
            assertFalse(client.isSqlLoggingEnabled());
            assertFalse(client.getSqlFormatter().isPretty());
        }
    }

    @Test
    void forwardsOverridesToTheBuiltClient() {
        try (var ctx = application(c -> {
        },
                "is-foreign-key-enabled-by-default", "false", "default-reference-fetch-type", "join-if-no-cache",
                "default-batch-size", "5", "default-list-batch-size", "6", "max-join-fetch-depth", "0",
                "in-list-padding-enabled", "true", "expanded-in-list-padding-enabled", "true",
                "offset-optimizing-threshold", "0", "reverse-sort-optimization-enabled", "true",
                "constraint-violation-translatable", "false", "mutation-transaction-required", "true",
                "id-only-target-checking-level", "all", "default-dissociation-action-checkable", "false",
                "target-transferable", "true", "dissociation-logical-delete-enabled", "true",
                "max-command-join-count", "8", "default-type-change-allowed", "true",
                "default-save-returning-enabled", "false", "default-save-result-reads-all-properties", "true",
                "trigger-type", "binlog-only")) {
            var client = runtime(ctx);
            assertEquals(ForeignKeyStrategy.FAKE, client.getMetadataStrategy().getForeignKeyStrategy());
            assertEquals(ReferenceFetchType.JOIN_IF_NO_CACHE, client.getDefaultReferenceFetchType());
            assertEquals(5, client.getDefaultBatchSize());
            assertEquals(6, client.getDefaultListBatchSize());
            assertEquals(0, client.getMaxJoinFetchDepth());
            assertTrue(client.isInListPaddingEnabled());
            assertTrue(client.isExpandedInListPaddingEnabled());
            assertEquals(0, client.getOffsetOptimizingThreshold());
            assertTrue(client.isReverseSortOptimizationEnabled());
            assertFalse(client.isConstraintViolationTranslatable());
            assertTrue(client.isMutationTransactionRequired());
            assertEquals(IdOnlyTargetCheckingLevel.ALL, client.getIdOnlyTargetCheckingLevel());
            assertFalse(client.isDefaultDissociationActionCheckable());
            assertTrue(client.isTargetTransferable());
            assertTrue(client.isDissociationLogicalDeleteEnabled());
            assertEquals(8, client.getMaxCommandJoinCount());
            assertTrue(client.isDefaultTypeChangeAllowed());
            assertFalse(client.isDefaultSaveReturningEnabled());
            assertTrue(client.isDefaultSaveResultReadsAllProperties());
            assertEquals(TriggerType.BINLOG_ONLY, client.getTriggerType());
        }
    }
}
