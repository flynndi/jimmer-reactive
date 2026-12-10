package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

import java.util.OptionalInt;

@ConfigMapping(prefix = "quarkus.jimmer-reactive")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface JimmerReactiveConfig {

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
