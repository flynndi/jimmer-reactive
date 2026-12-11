package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

@ConfigMapping(prefix = "quarkus.jimmer-reactive")
@ConfigRoot(phase = ConfigPhase.BUILD_AND_RUN_TIME_FIXED)
public interface JimmerReactiveBuildTimeConfig {

    /** Whether to register a CDI-managed Jimmer client for each reactive PostgreSQL data source. */
    @WithDefault("true")
    boolean enabled();
}
