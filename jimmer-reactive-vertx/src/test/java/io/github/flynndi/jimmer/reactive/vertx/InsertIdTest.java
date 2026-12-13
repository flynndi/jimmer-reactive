package io.github.flynndi.jimmer.reactive.vertx;

import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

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
