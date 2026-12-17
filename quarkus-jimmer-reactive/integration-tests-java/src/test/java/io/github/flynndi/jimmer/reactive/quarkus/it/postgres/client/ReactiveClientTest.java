package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.client;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Collections;

import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.BookTestSupport;
import io.quarkus.test.junit.QuarkusTest;

@QuarkusTest
class ReactiveClientTest extends BookTestSupport {

    @Inject
    Instance<ReactiveJSqlClient> clients;

    @Test
    void usesJimmerDefaultsWhenNoClientPropertiesAreSet() {
        var runtime = assertInstanceOf(ReactiveJSqlClientImplementor.class, client);
        assertEquals(3, runtime.getMaxJoinFetchDepth());
        assertEquals(128, runtime.getDefaultBatchSize());
        assertEquals(16, runtime.getDefaultListBatchSize());
        assertFalse(runtime.isInListPaddingEnabled());
        assertFalse(runtime.isExpandedInListPaddingEnabled());
        assertTrue(runtime.isConstraintViolationTranslatable());
        assertTrue(client.getTriggers().isTransaction());
        assertSame(client.getTriggers(), client.getTriggers(true));
    }

    @Test
    void destroyingTheClientLeavesTheQuarkusPoolUsable() throws Exception {
        var handle = clients.getHandle();
        assertEquals("original", await(handle.get().findById(TempBook.class, 1L)).name());
        handle.destroy();

        var rows = await(pool.query("select 1").execute().toCompletionStage());
        assertEquals(1, rows.iterator().next().getInteger(0));
        assertEquals("original", await(clients.get().findById(TempBook.class, 1L)).name());
    }

    @Test
    void usesOneSqlImplementationAndTheDefaultPool() throws Exception {
        var loader = Thread.currentThread().getContextClassLoader();
        String tableClass = Table.class.getName().replace('.', '/') + ".class";
        assertEquals(1, Collections.list(loader.getResources(tableClass)).size());
        assertNull(loader.getResource("org/babyfish/jimmer/sql/JSqlClient.class"));
        assertNull(loader.getResource("io/github/flynndi/jimmer/reactive/kt/ReactiveKMutableRootQuery.class"));
        assertNull(loader.getResource("org/babyfish/jimmer/sql/kt/ast/table/KNonNullTable.class"));

        assertEquals("original", await(client.findById(TempBook.class, 1L)).name());
        var book = TempBookTable.$;
        assertEquals(1, await(client.createDelete(book).where(book.id().eq(1L)).execute()));
        assertNull(await(client.findById(TempBook.class, 1L)));
    }
}
