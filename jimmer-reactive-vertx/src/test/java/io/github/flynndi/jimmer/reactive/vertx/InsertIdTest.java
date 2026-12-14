package io.github.flynndi.jimmer.reactive.vertx;

import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreDraft;

class InsertIdTest {

    @Test
    void requiresExactlyOneReturnedBigint() {
        reject();
        reject(1L, 2L);
        reject((Object) null);
        reject("1");
        reject(1.5);
    }

    @Test
    void connectionWithoutOrderedBatchResultsStopsOnAnEmptyReturningRow() {
        var connection = new PendingInsertConnection();
        var first = StoreDraft.$.produce(d -> d.setName("first"));
        var second = StoreDraft.$.produce(d -> d.setName("second"));
        var later = StoreDraft.$.produce(d -> d.setName("later"));
        var result = connection.client().saveEntitiesCommand(List.of(first, second, later))
                .setMode(INSERT_ONLY).execute().toCompletableFuture();
        assertEquals(List.of(List.of("first")), connection.bindings);
        connection.reply(17L);
        assertEquals(List.of(List.of("first"), List.of("second")), connection.bindings);
        connection.reply();
        assertInstanceOf(ExecutionException.class, result.exceptionNow());
        assertEquals(2, connection.bindings.size());
        assertEquals(1, connection.acquired);
        assertEquals(1, connection.released);
    }

    private void reject(Object... ids) {
        var connection = new PendingInsertConnection();
        var store = StoreDraft.$.produce(d -> d.setName("first"));
        var result = connection.client().saveCommand(store).setMode(INSERT_ONLY).execute().toCompletableFuture();
        assertFalse(result.isDone());
        connection.reply(ids);
        assertInstanceOf(ExecutionException.class, result.exceptionNow());
        assertEquals(1, connection.released);
    }
}
