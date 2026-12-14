package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import org.babyfish.jimmer.sql.EnumType;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.runtime.IdOnlyTargetCheckingLevel;

import io.github.flynndi.jimmer.reactive.runtime.ReactiveSqlClientConfig;
import io.quarkus.runtime.annotations.ConfigGroup;
import io.smallrye.config.WithDefault;

@ConfigGroup
public interface JimmerDataSourceRuntimeConfig extends ReactiveSqlClientConfig {

    /** Whether the Jimmer client for this data source is active. */
    @WithDefault("true")
    boolean active();

    /** Transactional invalidation and retry settings for this data source. */
    TransactionCache transactionCache();

    @ConfigGroup
    interface TransactionCache {
        /** Enable the PostgreSQL invalidation log and this data source's CDI query cache factory. */
        @WithDefault("false")
        boolean enabled();

        /** Maximum number of committed records consumed in one transaction. */
        @WithDefault("32")
        int batchSize();

        /** Delay between flush attempts, including after a failed cache eviction. */
        @WithDefault("1s")
        Duration flushInterval();
    }

    /** Log executed statements and bindings. */
    @WithDefault("false")
    boolean showSql();

    /** Format generated SQL across multiple lines. */
    @WithDefault("false")
    boolean prettySql();

    /** Inline bound values in pretty SQL log output. */
    @WithDefault("false")
    boolean inlineSqlVariables();

    /** Application package or class prefixes to include in the SQL log. */
    Optional<List<String>> executorContextPrefixes();

    /** Explicit dialect class. Otherwise use the data source's Dialect bean or infer from db-kind and db-version. */
    Optional<String> dialect();

    /** Default schema for tables without an explicit schema. */
    Optional<String> defaultSchema();

    /** Default mapping for enums without an explicit strategy. */
    @WithDefault("NAME")
    EnumType.Strategy defaultEnumStrategy();

    /** Fetch strategy for references whose field fetch type is AUTO. */
    @WithDefault("SELECT")
    ReferenceFetchType defaultReferenceFetchType();

    /** Offset at which Jimmer can page IDs before joining the full rows. */
    @WithDefault("2147483647")
    OptionalInt offsetOptimizingThreshold();

    /** Read a page near the end in reverse order and restore its requested order. */
    @WithDefault("false")
    boolean reverseSortOptimizationEnabled();

    /** Use physical foreign keys when the mapping and dialect allow them. */
    @WithDefault("true")
    boolean isForeignKeyEnabledByDefault();

    /** Check existing children when no explicit dissociation action is configured. */
    @WithDefault("true")
    boolean defaultDissociationActionCheckable();

    /** Check id-only association targets according to the physical foreign-key mapping. */
    @WithDefault("NONE")
    IdOnlyTargetCheckingLevel idOnlyTargetCheckingLevel();

    /** Allow moving a child to a different parent by default. */
    @WithDefault("false")
    boolean targetTransferable();

    /** Allow logical deletion of detached children mapped with the DELETE dissociation action. */
    @WithDefault("false")
    boolean dissociationLogicalDeleteEnabled();

    /** Maximum join depth before a dissociation command queries target IDs separately. */
    @WithDefault("2")
    int maxCommandJoinCount();

    /** Maximum number of nested to-one associations to fetch with joins. */
    @WithDefault("3")
    OptionalInt maxJoinFetchDepth();

    /** Default number of keys to load per fetch batch. Must be at least one. */
    @WithDefault("128")
    OptionalInt defaultBatchSize();

    /** Default number of parent keys per batch when fetching a collection. Must be at least one. */
    @WithDefault("16")
    OptionalInt defaultListBatchSize();

    /** Whether to pad SQL IN lists by repeating the last value. */
    @WithDefault("false")
    boolean inListPaddingEnabled();

    /** Whether to pad tuple IN predicates expanded into individual comparisons. */
    @WithDefault("false")
    boolean expandedInListPaddingEnabled();

    /** Whether the client requires an active transaction before writing to the database. */
    @WithDefault("false")
    boolean mutationTransactionRequired();

    /** Whether save commands investigate constraint violations to produce specific save exceptions. */
    @WithDefault("true")
    boolean constraintViolationTranslatable();
}
