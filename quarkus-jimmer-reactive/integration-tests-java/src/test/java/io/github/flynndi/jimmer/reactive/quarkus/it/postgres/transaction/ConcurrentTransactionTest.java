package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.transaction;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.onContext;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.safeContext;
import static org.junit.jupiter.api.Assertions.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.TxEntryTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;

@QuarkusTest
@TestProfile(ConcurrentTransactionTest.Concurrent.class)
class ConcurrentTransactionTest extends TransactionRowsTestSupport {
    @Inject
    MutinyJSqlClient sql;
    @Inject
    TransactionTestSupport.Boundary boundary;

    public static class Concurrent extends Strict {
        @Override
        public Map<String, String> getConfigOverrides() {
            var config = new HashMap<>(super.getConfigOverrides());
            // Two active transactions plus the independent observer.
            config.put("quarkus.datasource.<default>.reactive.max-size", "3");
            return config;
        }
    }

    @Test
    void interleavedTransactionsSeeOnlyTheirOwnWritesAndFinishIndependently() throws Exception {
        var committing = safeContext(vertx);
        var rollingBack = safeContext(vertx);
        assertNotSame(committing, rollingBack);

        var firstWritten = new CompletableFuture<Void>();
        var secondWritten = new CompletableFuture<Void>();
        var firstRead = new CompletableFuture<List<Long>>();
        var readFirst = new CompletableFuture<Void>();
        var readSecond = new CompletableFuture<Void>();
        var commit = new CompletableFuture<Void>();
        var rollback = new IllegalStateException("roll back the second transaction");

        var first = onContext(committing, () -> boundary.run(() -> insert(sql, 11L)
                .invoke(() -> firstWritten.complete(null))
                .chain(() -> Uni.createFrom().completionStage(readFirst))
                .chain(this::visibleIds).invoke(firstRead::complete)
                .chain(() -> Uni.createFrom().completionStage(commit))));
        var second = onContext(rollingBack, () -> boundary.run(() -> insert(sql, 22L)
                .invoke(() -> secondWritten.complete(null))
                .chain(() -> Uni.createFrom().completionStage(readSecond))
                .chain(this::visibleIds).invoke(rows -> assertEquals(List.of(22L), rows))
                .chain(() -> Uni.createFrom().failure(rollback))));

        try {
            await(CompletableFuture.allOf(firstWritten, secondWritten));
            assertEquals(List.of(), ids());

            resume(committing, readFirst);
            assertEquals(List.of(11L), await(firstRead));
            resume(rollingBack, readSecond);
            assertSame(rollback, assertThrows(ExecutionException.class, () -> await(second)).getCause());
            assertEquals(List.of(), ids());

            resume(committing, commit);
            await(first);
            assertEquals(List.of(11L), ids());
        } finally {
            resume(committing, readFirst);
            resume(rollingBack, readSecond);
            resume(committing, commit);
        }
    }

    private Uni<List<Long>> visibleIds() {
        var entry = TxEntryTable.$;
        return sql.createQuery(entry).orderBy(entry.id()).select(entry.id()).execute();
    }

    private static void resume(Context context, CompletableFuture<Void> gate) {
        context.runOnContext(ignored -> gate.complete(null));
    }
}
