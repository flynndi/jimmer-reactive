package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import java.util.Map;

import org.eclipse.microprofile.config.spi.Converter;

import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.runtime.annotations.ConfigDocEnum;
import io.quarkus.runtime.annotations.ConfigDocMapKey;
import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithConverter;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithDefaults;
import io.smallrye.config.WithParentName;
import io.smallrye.config.WithUnnamedKey;

@ConfigMapping(prefix = "quarkus.jimmer-reactive")
@ConfigRoot(phase = ConfigPhase.BUILD_AND_RUN_TIME_FIXED)
public interface JimmerReactiveBuildTimeConfig {

    /** Whether to register a CDI-managed Jimmer client for each reactive PostgreSQL data source. */
    @WithDefault("true")
    boolean enabled();

    /**
     * Language of the managed clients. Kotlin also registers a Mutiny Kotlin client for each
     * data source and requires the {@code jimmer-reactive-sql-kotlin} dependency.
     */
    @WithDefault("java")
    @WithConverter(LanguageConverter.class)
    @ConfigDocEnum(enforceHyphenateValues = true)
    Language language();

    /** Fixed settings for the default and named data sources. */
    @ConfigDocMapKey("datasource-name")
    @WithParentName
    @WithDefaults
    @WithUnnamedKey(DataSourceUtil.DEFAULT_DATASOURCE_NAME)
    Map<String, JimmerDataSourceBuildTimeConfig> dataSources();

    enum Language {
        JAVA,
        KOTLIN
    }

    /** The default enum converter treats mixed-case values such as KoTlIn as separate words. */
    final class LanguageConverter implements Converter<Language> {
        @Override
        public Language convert(String value) {
            if (value.isEmpty()) {
                return null;
            }
            for (Language language : Language.values()) {
                if (language.name().equalsIgnoreCase(value)) {
                    return language;
                }
            }
            throw new IllegalArgumentException("Unknown language '" + value + "', expected java or kotlin");
        }
    }
}
