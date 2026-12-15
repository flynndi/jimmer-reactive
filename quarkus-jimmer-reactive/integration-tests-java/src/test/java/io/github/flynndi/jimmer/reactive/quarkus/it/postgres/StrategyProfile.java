package io.github.flynndi.jimmer.reactive.quarkus.it.postgres;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.Typed;
import jakarta.interceptor.AroundInvoke;
import jakarta.interceptor.InvocationContext;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;

import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.github.flynndi.jimmer.reactive.quarkus.it.BookProps;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTestProfile;

public class StrategyProfile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.of(
                "quarkus.datasource.\"inventory\".db-kind", "postgresql",
                "quarkus.datasource.\"inventory\".reactive.max-size", "1",
                "quarkus.datasource.\"ambiguous\".db-kind", "postgresql",
                "quarkus.datasource.\"ambiguous\".reactive.url", "postgresql://localhost/unused",
                "quarkus.datasource.\"duplicate\".db-kind", "postgresql",
                "quarkus.datasource.\"duplicate\".reactive.url", "postgresql://localhost/unused");
    }

    // The raw producer and the parameterized one must each be found exactly once.
    @Produces
    @ReactiveDataSource(DataSourceUtil.DEFAULT_DATASOURCE_NAME)
    @SuppressWarnings("rawtypes")
    ScalarProvider catalogNames() {
        return new Names("C:");
    }

    @Produces
    @ReactiveDataSource("inventory")
    ScalarProvider<String, String> inventoryNames() {
        return new Names("I:");
    }

    @Produces
    @ReactiveDataSource("unrelated")
    Names unrelated() {
        throw new AssertionError("Unrelated provider created");
    }

    @Produces
    @ReactiveDataSource("duplicate")
    Names first() {
        return new Names("first:");
    }

    @Produces
    @ReactiveDataSource("duplicate")
    Names second() {
        return new Names("second:");
    }

    @Produces
    @ReactiveDataSource("ambiguous")
    ReactiveUserIdGeneratorProvider ids1() {
        throw new AssertionError("Ambiguous provider created");
    }

    @Produces
    @ReactiveDataSource("ambiguous")
    ReactiveUserIdGeneratorProvider ids2() {
        throw new AssertionError("Ambiguous provider created");
    }

    private record Names(String prefix) implements ScalarProvider<String, String> {
        @Override
        public List<ImmutableProp> getHandledProps() {
            return List.of(BookProps.NAME.unwrap());
        }

        @Override
        public String toScalar(String value) {
            return value.substring(prefix.length());
        }

        @Override
        public String toSql(String value) {
            return prefix + value;
        }
    }

    // The producer's client proxy exposes Filter, while its target carries the type argument.
    @Produces
    @ApplicationScoped
    @ReactiveDataSource("inventory")
    Filter<BookProps> filter(Visibility visibility) {
        return visibility;
    }

    @ApplicationScoped
    @Typed(Visibility.class)
    static class Visibility implements Filter<BookProps> {
        private final AtomicInteger calls = new AtomicInteger();

        int calls() {
            return calls.get();
        }

        @AroundInvoke
        Object count(InvocationContext context) throws Exception {
            if (context.getMethod().getName().equals("filter")) {
                calls.incrementAndGet();
            }
            return context.proceed();
        }

        @Override
        public void filter(FilterArgs<BookProps> args) {
            args.where(args.getTable().id().gt(0L));
        }
    }
}
