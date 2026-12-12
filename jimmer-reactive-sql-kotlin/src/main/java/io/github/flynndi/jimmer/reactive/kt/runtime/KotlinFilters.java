package io.github.flynndi.jimmer.reactive.kt.runtime;

import org.babyfish.jimmer.sql.filter.FilterConfig;
import org.babyfish.jimmer.sql.kt.filter.KFilterDsl;

import java.util.function.Consumer;

/** KFilterDsl's constructor is internal in Kotlin and public on the JVM. */
public final class KotlinFilters {
    private KotlinFilters() {}

    public static Consumer<FilterConfig> configure(Consumer<KFilterDsl> block) {
        return config -> block.accept(new KFilterDsl(config));
    }
}
