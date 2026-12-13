package io.github.flynndi.jimmer.reactive.vertx;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactivePageSource;

class ReactivePageFactoryTest {

    private record CustomPage(List<Long> rows, long total, ReactivePageSource source) {
    }

    @Test
    void suppliesRequestedMetadataForBothPopulatedAndOutOfRangePages() {
        var connection = new PendingTreeConnection();
        var tree = TreeNodeTable.$;
        var query = PendingTreeConnection.client(connection).createQuery(tree).orderBy(tree.id()).select(tree.id());
        var populated = query.fetchPage(1, 2, CustomPage::new).toCompletableFuture();
        connection.reply(row(10L));
        connection.reply(row(3L), row(4L));
        assertEquals(new CustomPage(List.of(3L, 4L), 10L, new ReactivePageSource(1, 2)), populated.resultNow());

        var empty = query.fetchPage(5, 2, CustomPage::new).toCompletableFuture();
        connection.reply(row(10L));
        assertEquals(new CustomPage(List.of(), 10L, new ReactivePageSource(5, 2)), empty.resultNow());
    }

    @Test
    void propagatesFactoryFailureAndReturnsTheConnectionForReuse() {
        var connection = new PendingTreeConnection();
        var tree = TreeNodeTable.$;
        var query = PendingTreeConnection.client(connection).createQuery(tree).select(tree.id());
        var failure = new IllegalStateException("custom page failed");
        var result = query.fetchPage(0, 1, (rows, total, source) -> {
            throw failure;
        }).toCompletableFuture();

        connection.reply(row(2L));
        assertEquals(0, connection.releases);
        connection.reply(row(1L));
        assertSame(failure, result.exceptionNow());
        assertEquals(1, connection.releases);

        var next = query.fetchFirst().toCompletableFuture();
        connection.reply(row(2L));
        assertEquals(2L, next.resultNow());
        assertEquals(2, connection.releases);
    }
}
