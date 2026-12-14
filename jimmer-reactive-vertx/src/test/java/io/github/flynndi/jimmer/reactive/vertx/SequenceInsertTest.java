package io.github.flynndi.jimmer.reactive.vertx;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.model.TreeNodeDraft;
import org.junit.jupiter.api.Test;

class SequenceInsertTest {

    private final PendingTreeConnection connection = new PendingTreeConnection();

    private CompletableFuture<?> insert() {
        var client = PendingTreeConnection.builder(connection).setDialect(new PostgresDialect()).build();
        var node = TreeNodeDraft.$.produce(d -> d.setName("pending"));
        var result = client.saveCommand(node).setMode(INSERT_ONLY).execute().toCompletableFuture();
        assertEquals(List.of(List.of()), connection.bindings);
        return result;
    }

    @Test
    void sequenceFailureSkipsInsertAndPreservesTheDriverError() {
        var result = insert();
        var failure = new IllegalStateException("sequence unavailable");
        connection.reject(failure);
        assertSame(failure, result.exceptionNow());
        assertEquals(1, connection.bindings.size());
        assertEquals(1, connection.releases);
    }

    @Test
    void rejectsAmbiguousSequenceResultsBeforeWriting() {
        var result = insert();
        connection.reply(row(41L), row(42L));
        assertInstanceOf(ExecutionException.class, result.exceptionNow());
        assertEquals(1, connection.bindings.size());
    }

    @Test
    void cancellationDrainsTheSequenceReadWithoutWriting() {
        var result = insert();
        assertTrue(result.cancel(false));
        assertEquals(0, connection.releases);
        connection.reply(row(41L));
        assertEquals(1, connection.bindings.size());
        assertEquals(1, connection.releases);
    }
}
