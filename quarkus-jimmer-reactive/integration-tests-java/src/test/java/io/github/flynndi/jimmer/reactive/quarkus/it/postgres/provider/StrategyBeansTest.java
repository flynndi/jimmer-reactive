package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.provider;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.AmbiguousResolutionException;
import jakarta.enterprise.inject.CreationException;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.Typed;
import jakarta.inject.Inject;
import jakarta.interceptor.AroundInvoke;
import jakarta.interceptor.InvocationContext;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookProps;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookTable;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(StrategyBeansTest.Profile.class)
class StrategyBeansTest {
    @Inject
    ReactiveJSqlClient catalog;
    @Inject
    Pool pool;
    @Inject
    @ReactiveDataSource("inventory")
    ReactiveJSqlClient inventory;
    @Inject
    @ReactiveDataSource("inventory")
    Pool stock;
    @Inject
    @ReactiveDataSource("ambiguous")
    Instance<ReactiveJSqlClient> ambiguous;
    @Inject
    @ReactiveDataSource("duplicate")
    Instance<ReactiveJSqlClient> duplicate;
    @Inject
    Profile.Visibility visibility;

    @Test
    void writesAndBindsUsingTheSameLocalProviderAndInvokesTheFilterThroughCdi() throws Exception {
        verify(catalog, pool, "C:Book");
        assertEquals(0, visibility.calls());
        verify(inventory, stock, "I:Book");
        assertEquals(1, visibility.calls());
    }

    private static void verify(ReactiveJSqlClient client, Pool pool, String stored) throws Exception {
        await(pool.query("create temporary table jimmer_book(id bigint primary key, name text)").execute().toCompletionStage());
        try {
            var book = TempBookDraft.$.produce(d -> d.setId(7L).setName("Book"));
            await(client.saveCommand(book).setMode(INSERT_ONLY).execute());
            var rows = await(pool.query("select name from pg_temp.jimmer_book").execute().toCompletionStage());
            assertEquals(stored, rows.iterator().next().getString(0));
            var t = TempBookTable.$;
            assertEquals(List.of("Book"), await(client.createQuery(t).where(t.name().eq("Book")).select(t.name()).execute()));
        } finally {
            await(pool.query("drop table pg_temp.jimmer_book").execute().toCompletionStage());
        }
    }

    @Test
    void identifiesTheAmbiguousStrategyAndItsDataSource() {
        var failure = assertThrows(CreationException.class, ambiguous::get);
        var cause = assertInstanceOf(AmbiguousResolutionException.class, failure.getCause());
        assertTrue(cause.getMessage().contains(ReactiveUserIdGeneratorProvider.class.getName()));
        assertTrue(cause.getMessage().contains("'ambiguous'"));
    }

    @Test
    void duplicatePropertyProvidersAreRejectedByTheBuilder() {
        var failure = assertThrows(CreationException.class, duplicate::get);
        assertTrue(failure.getCause().getMessage().contains("TempBook.name"), failure::toString);
    }

    public static class Profile implements QuarkusTestProfile {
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
                return List.of(TempBookProps.NAME.unwrap());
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
        Filter<TempBookProps> filter(Visibility visibility) {
            return visibility;
        }

        @ApplicationScoped
        @Typed(Visibility.class)
        static class Visibility implements Filter<TempBookProps> {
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
            public void filter(FilterArgs<TempBookProps> args) {
                args.where(args.getTable().id().gt(0L));
            }
        }
    }
}
