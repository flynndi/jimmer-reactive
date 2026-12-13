package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import java.util.Map;

import org.babyfish.jimmer.sql.runtime.DatabaseValidationMode;

import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.runtime.annotations.ConfigDocMapKey;
import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithDefaults;
import io.smallrye.config.WithParentName;
import io.smallrye.config.WithUnnamedKey;

@ConfigMapping(prefix = "quarkus.jimmer-reactive")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface JimmerReactiveConfig {

    /** Check mapped PostgreSQL tables on all active data sources before transaction-cache initialization. */
    @WithDefault("NONE")
    DatabaseValidationMode databaseValidationMode();

    /** Reactive SQL client settings for the default and named data sources. */
    @ConfigDocMapKey("datasource-name")
    @WithParentName
    @WithDefaults
    @WithUnnamedKey(DataSourceUtil.DEFAULT_DATASOURCE_NAME)
    Map<String, JimmerDataSourceRuntimeConfig> dataSources();
}
