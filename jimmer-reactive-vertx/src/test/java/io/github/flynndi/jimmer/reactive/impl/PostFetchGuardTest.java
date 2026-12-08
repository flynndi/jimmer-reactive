package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.vertx.model.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class PostFetchGuardTest {

    @Test
    void rejectsAssociationBeforeBorrowing() {
        var client = (JSqlClientImplementor) QueryClients.newBuilder()
                .setEntityManager(new EntityManager(Shelf.class, Book.class)).build();
        var calls = new AtomicInteger();
        var execution = new QueryExecution(client, ReactiveConnectionManager.of(
                () -> { calls.incrementAndGet(); throw new AssertionError("Unexpected acquisition"); },
                c -> fail("Unexpected release")
        ), ReactiveExecutor.DEFAULT, null);
        var shelf = ShelfTable.$;
        var query = client.createQuery(shelf)
                .select(shelf.fetch(ShelfFetcher.$.book(BookFetcher.$.name())));
        var failure = execution.execute(query).toCompletableFuture().exceptionNow();
        assertInstanceOf(UnsupportedOperationException.class, failure);
        assertTrue(failure.getMessage().contains("additional SQL"));
        assertEquals(0, calls.get());
    }
}
