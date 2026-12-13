package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveBuildTimeConfig;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveBuildTimeConfig.Language;
import io.smallrye.config.ConfigValidationException;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.smallrye.config.common.MapBackedConfigSource;

class LanguageConfigTest {

    private static final String KEY = "quarkus.jimmer-reactive.language";

    @Test
    void defaultsToJavaAndAcceptsMixedCase() {
        assertEquals(Language.JAVA, language(Map.of()));
        assertEquals(Language.JAVA, language(Map.of(KEY, "JAVA")));
        assertEquals(Language.KOTLIN, language(Map.of(KEY, "KoTlIn")));
    }

    @Test
    void invalidLanguageIncludesTheKeyAndValidChoices() {
        var error = assertThrows(ConfigValidationException.class, () -> language(Map.of(KEY, "scala")));
        assertTrue(error.getMessage().contains(KEY), error::getMessage);
        assertTrue(error.getMessage().contains("scala"), error::getMessage);
        assertTrue(error.getMessage().contains("java or kotlin"), error::getMessage);
    }

    private static Language language(Map<String, String> properties) {
        return new SmallRyeConfigBuilder()
                .withMapping(JimmerReactiveBuildTimeConfig.class)
                .withSources(new MapBackedConfigSource("test", properties) {
                })
                .build().getConfigMapping(JimmerReactiveBuildTimeConfig.class).language();
    }
}
