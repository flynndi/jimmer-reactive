package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;

import org.babyfish.jimmer.sql.event.AssociationEvent;
import org.babyfish.jimmer.sql.event.AssociationListener;
import org.babyfish.jimmer.sql.event.TriggerType;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.model.save.*;

@SuppressWarnings("deprecation")
class PostgresTriggerSourceTest extends PostgresSaveSupport {

    @Test
    void externalListenersNeverRequestTransactionSnapshots() throws Exception {
        await(observer.query("insert into store(name) values ('old')").execute());
        var store = StoreTable.$;
        var external = clientBuilder(false).setTriggerType(TriggerType.BINLOG_ONLY).build();
        assertFalse(external.getTriggers().isTransaction());
        assertThrows(IllegalStateException.class, () -> external.getTriggers(true));
        external.getTriggers().addEntityListener(Store.class, event -> fail("Unexpected transactional delivery"));
        assertEquals(1, await(external.createUpdate(store).set(store.name(), "first").execute()));

        var client = clientBuilder(false).setTriggerType(TriggerType.BOTH).build();
        var events = new ArrayList<String>();
        client.getTriggers().addEntityListener(Store.class, e -> events.add("external-" + e.getId()));
        assertEquals(1, await(client.createUpdate(store).set(store.name(), "second").execute()));
        assertTrue(statements.isEmpty(), statements::toString);
        assertTrue(events.isEmpty());
        client.getTriggers(true).addEntityListener(Store.class, e -> events.add("tx-" + e.getId()));
        transaction(client, sql -> sql.createUpdate(store).set(store.name(), "third").execute());
        assertEquals(List.of("tx-101"), events);
        client.getTriggers().fireEntityTableChange(null, StoreDraft.$.produce(d -> d.setId(101)), "external");
        assertEquals(List.of("tx-101", "external-101"), events);
    }

    @Test
    void associationListenersAloneSeeBothEndsOfAForeignKeyTransfer() throws Exception {
        await(observer.query("""
                insert into store(name) values ('old'), ('new');
                insert into store_book(name, store_id) values ('moved',101)
                """).execute());
        var client = client(false);
        assertEquals(TriggerType.TRANSACTION_ONLY, client.getTriggerType());
        assertSame(client.getTriggers(), client.getTriggers(true));
        assertThrows(IllegalStateException.class, client::getBinLog);
        var changes = new ArrayList<AssociationEvent>();
        AssociationListener listener = changes::add;
        client.getTriggers().addAssociationListener(StoreBookProps.STORE, listener);
        client.getTriggers().addAssociationListener(StoreProps.BOOKS, listener);
        var book = StoreBookTable.$;
        transaction(client, sql -> sql.createUpdate(book).set(book.store().id(), 102L).execute());
        assertEquals(List.of(
                new AssociationEvent(StoreBookProps.STORE.unwrap(), 501L, 101L, 102L, null),
                new AssociationEvent(StoreProps.BOOKS.unwrap(), 101L, 501L, null, null),
                new AssociationEvent(StoreProps.BOOKS.unwrap(), 102L, null, 501L, null)), changes);
        client.getTriggers().removeAssociationListener(StoreBookProps.STORE, listener);
        client.getTriggers().removeAssociationListener(StoreProps.BOOKS, listener);
        statements.clear();
        assertEquals(1, await(client.createUpdate(book).set(book.store().id(), 101L).execute()));
        assertTrue(statements.isEmpty());
        assertEquals(3, changes.size());
    }
}
