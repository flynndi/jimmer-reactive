package io.github.flynndi.jimmer.reactive.quarkus.it.postgres;

import static io.github.flynndi.jimmer.reactive.quarkus.it.BookTestSupport.await;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import jakarta.enterprise.inject.AmbiguousResolutionException;
import jakarta.enterprise.inject.CreationException;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.github.flynndi.jimmer.reactive.quarkus.it.BookDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.BookTable;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(StrategyProfile.class)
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
    StrategyProfile.Visibility visibility;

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
            var book = BookDraft.$.produce(d -> d.setId(7L).setName("Book"));
            await(client.saveCommand(book).setMode(INSERT_ONLY).execute());
            var rows = await(pool.query("select name from pg_temp.jimmer_book").execute().toCompletionStage());
            assertEquals(stored, rows.iterator().next().getString(0));
            var t = BookTable.$;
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
        assertTrue(failure.getCause().getMessage().contains("Book.name"), failure::toString);
    }
}
