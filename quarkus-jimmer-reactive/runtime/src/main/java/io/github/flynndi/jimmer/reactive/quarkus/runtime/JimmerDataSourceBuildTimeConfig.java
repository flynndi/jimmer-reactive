package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import io.quarkus.runtime.annotations.ConfigGroup;
import org.babyfish.jimmer.sql.event.TriggerType;

import java.util.Optional;

@ConfigGroup
public interface JimmerDataSourceBuildTimeConfig {

    /**
     * Source of change events for this data source. If absent, the client's transaction
     * listeners remain available. Transaction cache invalidation is configured independently.
     */
    Optional<TriggerType> triggerType();
}
