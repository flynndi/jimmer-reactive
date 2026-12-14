package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import java.time.Duration;
import java.time.ZoneId;
import java.util.List;

import org.babyfish.jimmer.sql.EnumType;
import org.babyfish.jimmer.sql.event.TriggerType;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.runtime.DatabaseValidationMode;
import org.babyfish.jimmer.sql.runtime.IdOnlyTargetCheckingLevel;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveSqlClientConfig;

/**
 * SQL options for the single ConnectionFactory selected by Spring Boot.
 *
 * @param enabled enable the Jimmer reactive client auto-configuration
 * @param language client language. Kotlin requires jimmer-reactive-sql-kotlin
 * @param databaseValidationMode validate PostgreSQL mappings at startup before cache log initialization
 * @param dialect fully qualified dialect class name, overriding the Dialect bean or the ConnectionFactory metadata
 * @param defaultSchema schema used if the application supplies no DatabaseSchemaStrategy
 * @param zoneId time zone for mapping temporal values if the application supplies no ZoneId
 * @param defaultEnumStrategy mapping for enum properties with no explicit strategy
 * @param isForeignKeyEnabledByDefault assume real foreign keys when the dialect supports them
 * @param defaultReferenceFetchType default strategy for fetching references. AUTO is not a valid default
 * @param defaultBatchSize maximum batch size for fetching references
 * @param defaultListBatchSize maximum batch size for fetching collections
 * @param maxJoinFetchDepth maximum depth of joined references. Zero disables join fetching
 * @param inListPaddingEnabled pad scalar IN lists to reduce distinct SQL shapes
 * @param expandedInListPaddingEnabled pad expanded tuple predicates on dialects without tuple IN support
 * @param offsetOptimizingThreshold offset at which eligible queries can page by ID first
 * @param reverseSortOptimizationEnabled allow reverse ordering for pages near the end
 * @param constraintViolationTranslatable translate supported constraint violations into Jimmer save errors
 * @param mutationTransactionRequired require writes to participate in the selected Spring R2DBC transaction
 * @param idOnlyTargetCheckingLevel validation level for associated objects specified by ID
 * @param defaultDissociationActionCheckable check dissociation by default when no action is specified
 * @param targetTransferable allow a child to be transferred to a different parent by default
 * @param dissociationLogicalDeleteEnabled allow logical deletion when removing associated rows
 * @param maxCommandJoinCount maximum joins for mutation commands, from 0 through 8
 * @param defaultTypeChangeAllowed allow saving a different subtype of an existing entity
 * @param defaultSaveReturningEnabled use RETURNING for supported save operations
 * @param defaultSaveResultReadsAllProperties read all properties of the saved entity by default
 * @param showSql log SQL at INFO on the ReactiveExecutor logger
 * @param prettySql format logged SQL across multiple lines
 * @param inlineSqlVariables include values in pretty SQL logs. Values may contain sensitive data
 * @param executorContextPrefixes application class name prefixes captured for SQL diagnostics
 * @param triggerType source of Jimmer events. Defaults to the core client's trigger policy
 * @param transactionCache transactional cache invalidation settings
 */
@ConfigurationProperties("jimmer.reactive")
public record JimmerReactiveProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("JAVA") Language language,
        @DefaultValue("NONE") DatabaseValidationMode databaseValidationMode,
        String dialect,
        String defaultSchema,
        ZoneId zoneId,
        @DefaultValue("NAME") EnumType.Strategy defaultEnumStrategy,
        @DefaultValue("true") boolean isForeignKeyEnabledByDefault,
        @DefaultValue("SELECT") ReferenceFetchType defaultReferenceFetchType,
        @DefaultValue("128") int defaultBatchSize,
        @DefaultValue("16") int defaultListBatchSize,
        @DefaultValue("3") int maxJoinFetchDepth,
        boolean inListPaddingEnabled,
        boolean expandedInListPaddingEnabled,
        @DefaultValue("2147483647") int offsetOptimizingThreshold,
        boolean reverseSortOptimizationEnabled,
        @DefaultValue("true") boolean constraintViolationTranslatable,
        boolean mutationTransactionRequired,
        @DefaultValue("NONE") IdOnlyTargetCheckingLevel idOnlyTargetCheckingLevel,
        @DefaultValue("true") boolean defaultDissociationActionCheckable,
        boolean targetTransferable,
        boolean dissociationLogicalDeleteEnabled,
        @DefaultValue("2") int maxCommandJoinCount,
        boolean defaultTypeChangeAllowed,
        @DefaultValue("true") boolean defaultSaveReturningEnabled,
        boolean defaultSaveResultReadsAllProperties,
        boolean showSql,
        boolean prettySql,
        boolean inlineSqlVariables,
        List<String> executorContextPrefixes,
        TriggerType triggerType,
        @DefaultValue TransactionCache transactionCache) implements ReactiveSqlClientConfig {

    public enum Language {
        JAVA,
        KOTLIN
    }

    /**
     * @param enabled record transactional invalidations and manage delivery unless the application supplies an operator
     * @param batchSize maximum committed records per delivery
     * @param flushInterval delay between completed batches
     */
    public record TransactionCache(
            boolean enabled, @DefaultValue("32") int batchSize, @DefaultValue("1s") Duration flushInterval) {
    }

    public JimmerReactiveProperties {
        executorContextPrefixes = executorContextPrefixes == null ? List.of() : List.copyOf(executorContextPrefixes);
        require(defaultReferenceFetchType != ReferenceFetchType.AUTO, "default-reference-fetch-type must not be AUTO");
        require(defaultBatchSize > 0, "default-batch-size must be positive");
        require(defaultListBatchSize > 0, "default-list-batch-size must be positive");
        require(maxJoinFetchDepth >= 0, "max-join-fetch-depth must be non-negative");
        require(offsetOptimizingThreshold >= 0, "offset-optimizing-threshold must be non-negative");
        require(maxCommandJoinCount >= 0 && maxCommandJoinCount <= 8, "max-command-join-count must be between 0 and 8");
        if (transactionCache.enabled()) {
            require(transactionCache.batchSize() > 0, "transaction-cache.batch-size must be positive");
            require(transactionCache.flushInterval().compareTo(Duration.ofMillis(1)) >= 0,
                    "transaction-cache.flush-interval must be at least one millisecond");
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition)
            throw new IllegalArgumentException("jimmer.reactive." + message);
    }

    void configure(ReactiveJSqlClient.Builder builder) {
        ReactiveSqlClientConfig.configure(builder, this);
        builder.setDefaultBatchSize(defaultBatchSize)
                .setDefaultListBatchSize(defaultListBatchSize)
                .setMaxJoinFetchDepth(maxJoinFetchDepth)
                .setOffsetOptimizingThreshold(offsetOptimizingThreshold)
                .setDefaultTypeChangeAllowed(defaultTypeChangeAllowed)
                .setDefaultSaveReturningEnabled(defaultSaveReturningEnabled)
                .setDefaultSaveResultReadsAllProperties(defaultSaveResultReadsAllProperties)
                .setExecutorContextPrefixes(executorContextPrefixes)
                .setTriggerType(triggerType);
    }
}
