package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.event;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.onContext;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.safeContext;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Default;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.sql.event.AssociationEvent;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.event.TriggerType;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.ReadingMemberProps;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.BookTestSupport;
import io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport;
import io.quarkus.arc.properties.IfBuildProperty;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(MutationEventTest.Sources.class)
class MutationEventTest extends BookTestSupport {

    public static class Sources implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of(
                    "quarkus.datasource.\"inventory\".db-kind", "postgresql",
                    "quarkus.datasource.\"inventory\".reactive.max-size", "1",
                    "quarkus.datasource.\"audit\".db-kind", "postgresql",
                    "quarkus.datasource.\"audit\".reactive.url", "${quarkus.datasource.<default>.reactive.url}",
                    "quarkus.jimmer-reactive.\"audit\".trigger-type", "both",
                    "quarkus.jimmer-reactive.<default>.trigger-type", "binlog-only",
                    "quarkus.jimmer-reactive.\"inventory\".trigger-type", "transaction-only");
        }
    }

    @Singleton
    @IfBuildProperty(name = "quarkus.jimmer-reactive.<default>.trigger-type", stringValue = "binlog-only")
    static class Recorder {
        final List<String> catalog = new ArrayList<>();
        final List<String> inventory = new ArrayList<>();
        final List<Object> follows = new ArrayList<>();
        final List<Object> audit = new ArrayList<>();

        void audit(@Observes @ReactiveDataSource("audit") EntityEvent<?> event) {
            audit.add(event.getReason());
        }

        void catalog(@Observes @Default EntityEvent<TempBook> event) {
            catalog.add(event.getNewEntity().name());
        }

        void stock(@Observes @ReactiveDataSource("inventory") EntityEvent<TempBook> event) {
            inventory.add(event.getNewEntity().name());
        }

        void follows(@Observes @ReactiveDataSource("inventory") AssociationEvent event) {
            assertEquals(ReadingMemberProps.FOLLOWING.unwrap(), event.getImmutableProp());
            follows.add(event.getAttachedTargetId());
        }
    }

    @Inject
    Recorder events;
    @Inject
    Vertx vertx;
    @Inject
    TransactionTestSupport.Boundary boundary;
    @Inject
    @ReactiveDataSource("audit")
    ReactiveJSqlClient audit;
    @Inject
    @ReactiveDataSource("inventory")
    ReactiveJSqlClient inventory;
    @Inject
    @ReactiveDataSource("inventory")
    MutinyJSqlClient mutiny;
    @Inject
    @ReactiveDataSource("inventory")
    Pool stock;

    @Test
    @SuppressWarnings("deprecation")
    void triggerSourceDoesNotEnableTheTransactionCache() {
        assertEquals(TriggerType.BINLOG_ONLY, client.getTriggerType());
        assertFalse(client.getTriggers().isTransaction());
        assertThrows(IllegalStateException.class, () -> client.getTriggers(true));
        assertEquals(TriggerType.TRANSACTION_ONLY, inventory.getTriggerType());
        assertTrue(inventory.getTriggers().isTransaction());
        assertThrows(IllegalStateException.class, inventory::getBinLog);
        assertNull(((ReactiveJSqlClientImplementor) client).getTransactionCacheOperator());
        assertNull(((ReactiveJSqlClientImplementor) inventory).getTransactionCacheOperator());
    }

    @Test
    void wildcardObserverReceivesExactlyOneEventPerSource() {
        var book = TempBookDraft.$.produce(d -> d.setId(1L).setName("audit"));
        audit.getTriggers().fireEntityTableChange(null, book, "external");
        audit.getTriggers(true).fireEntityTableChange(null, book, "transaction");
        assertEquals(List.of("external", "transaction"), events.audit);
    }

    @Test
    void onlyMatchingObserversSeeExternalAndPreCommitChangesForTheSameId() throws Exception {
        var book = TempBookTable.$;
        // An external-only observer cannot require snapshots or an enclosing transaction for this write.
        assertEquals(1, await(client.createUpdate(book).set(book.name(), "catalog").execute()));
        assertTrue(events.catalog.isEmpty());
        var json = JsonCodec.jsonCodec().treeReader();
        client.getBinLog().accept("pg_temp.jimmer_book", json.read("{\"id\":1,\"name\":\"original\"}"),
                json.read("{\"id\":1,\"name\":\"catalog\"}"));
        assertEquals(List.of("catalog"), events.catalog);
        assertTrue(events.inventory.isEmpty());

        await(stock
                .query("""
                        create temporary table jimmer_book as select 1::bigint id, 'stock'::text name;
                        create temporary table jr_member_follow(member_id bigint, followed_id bigint, primary key(member_id, followed_id))
                        """)
                .execute().toCompletionStage());
        try {
            var rollback = new IllegalStateException("after delivery");
            var result = onContext(safeContext(vertx),
                    () -> boundary.run(() -> mutiny.createUpdate(book).set(book.name(), "changed").execute()
                            .chain(count -> mutiny.getAssociations(ReadingMemberProps.FOLLOWING).insert(1L, 7L))
                            .invoke(count -> {
                                assertEquals(List.of("changed"), events.inventory);
                                assertEquals(List.of(7L), events.follows);
                                assertEquals(List.of("catalog"), events.catalog);
                                throw rollback;
                            })));
            assertSame(rollback, assertThrows(ExecutionException.class, () -> await(result)).getCause());
            assertEquals("stock", await(inventory.findById(TempBook.class, 1L)).name());
            assertEquals(0, await(stock.query("select * from jr_member_follow").execute().toCompletionStage()).size());
        } finally {
            await(stock.query("drop table if exists pg_temp.jimmer_book, pg_temp.jr_member_follow")
                    .execute().toCompletionStage());
        }
    }
}
