package io.github.flynndi.jimmer.reactive.vertx;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.babyfish.jimmer.sql.runtime.TupleMapper;
import org.junit.jupiter.api.Test;

class ReactiveTupleMapperTest {

    private final PendingTreeConnection connection = new PendingTreeConnection();
    private final TreeNodeTable node = TreeNodeTable.$;

    private record Mapper<R>(List<Selection<?>> getSelections, Function<Object[], R> map) implements TupleMapper<R> {
        @Override
        public R createTuple(Object[] args) {
            return map.apply(args);
        }
    }

    private record Child(long id, String parent) {
    }

    @Test
    void mapsEachRowOnceAfterTheSecondColumnHasLoaded() {
        var calls = new AtomicInteger();
        var fetcher = TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name());
        var mapper = new Mapper<>(List.of(node.id(), node.fetch(fetcher)), args -> {
            calls.incrementAndGet();
            var parent = ((TreeNode) args[1]).parent();
            return new Child((Long) args[0], parent != null ? parent.name() : null);
        });
        var result = PendingTreeConnection.client(connection).createQuery(node)
                .select(mapper).execute().toCompletableFuture();
        connection.reply(row(9L, 9L, 1L), row(2L, 2L, null));
        assertEquals(0, calls.get());
        assertFalse(result.isDone());
        connection.reply(row(1L, "root"));
        assertEquals(List.of(new Child(9L, "root"), new Child(2L, null)), result.resultNow());
        assertEquals(2, calls.get());
        assertEquals(1, connection.releases);
    }

    @Test
    void scalarMapperFailureCompletesTheStageAndReleasesTheLease() {
        var failure = new IllegalStateException("mapping");
        var mapper = new Mapper<String>(List.of(node.name()), args -> {
            throw failure;
        });
        var result = PendingTreeConnection.client(connection).createQuery(node)
                .select(mapper).execute().toCompletableFuture();
        connection.reply(row("root"));
        assertSame(failure, result.exceptionNow());
        assertEquals(1, connection.releases);
    }

    @Test
    void rejectsTwoIndependentAssociationColumnsBeforeExecuting() {
        var parent = node.fetch(TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name()));
        var children = node.fetch(TreeNodeFetcher.$.childNodes());
        var result = PendingTreeConnection.client(connection).createQuery(node)
                .select(parent, children).execute().toCompletableFuture();
        assertInstanceOf(UnsupportedOperationException.class, result.exceptionNow());
        assertTrue(connection.bindings.isEmpty());
        assertEquals(0, connection.releases);
    }
}
