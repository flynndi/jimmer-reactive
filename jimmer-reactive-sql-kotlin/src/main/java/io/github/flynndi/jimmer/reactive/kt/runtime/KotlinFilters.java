package io.github.flynndi.jimmer.reactive.kt.runtime;

import java.util.function.Consumer;

import org.babyfish.jimmer.sql.di.AopProxyProvider;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterConfig;
import org.babyfish.jimmer.sql.kt.filter.KFilter;
import org.babyfish.jimmer.sql.kt.filter.KFilterDsl;
import org.babyfish.jimmer.sql.kt.filter.impl.JavaFiltersKt;

/** JVM access to Jimmer's Kotlin filter DSL and filter conversion. */
public final class KotlinFilters {
    private KotlinFilters() {
    }

    public static Consumer<FilterConfig> configure(Consumer<KFilterDsl> block) {
        return config -> block.accept(new KFilterDsl(config));
    }

    public static Filter<?> toJavaFilter(KFilter<?> filter, AopProxyProvider aop) {
        return JavaFiltersKt.toJavaFilter(KotlinFilterMetadataKt.withMetadata(filter, aop));
    }
}
