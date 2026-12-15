package io.github.flynndi.jimmer.reactive.vertx;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.ast.impl.table.FetcherSelectionImpl;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.model.*;
import io.github.flynndi.jimmer.reactive.vertx.model.offline.*;

class FetchConversionTest {

    @Test
    void runsTheConverterOnceAfterLoadingTheBook() {
        var connection = new PendingTreeConnection();
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Shelf.class, Book.class))
                .setConnectionManager(ReactiveConnectionManager.of(
                        () -> completedFuture(connection), c -> completedFuture(null)))
                .build();
        var shelf = ShelfTable.$;
        var calls = new AtomicInteger();
        var selection = new FetcherSelectionImpl<>(shelf, ShelfFetcher.$.book(BookFetcher.$.name()),
                (Shelf value) -> {
                    calls.incrementAndGet();
                    return value.book().name();
                });
        var result = client.createQuery(shelf).select(selection).execute().toCompletableFuture();
        connection.reply(row(1L, 7L));
        assertEquals(0, calls.get());
        connection.reply(row(7L, "Jimmer"));
        assertEquals(List.of("Jimmer"), result.resultNow());
        assertEquals(1, calls.get());
    }

    @Test
    void scalarConversionNeedsNoAssociationQuery() {
        var connection = new PendingTreeConnection();
        var node = TreeNodeTable.$;
        var selection = new FetcherSelectionImpl<>(node, TreeNodeFetcher.$.name(), (TreeNode n) -> n.name());
        var result = PendingTreeConnection.client(connection).createQuery(node)
                .select(selection).execute().toCompletableFuture();
        connection.reply(row(2L, "Food"));
        assertEquals(List.of("Food"), result.resultNow());
        assertEquals(1, connection.bindings.size());
    }
}
