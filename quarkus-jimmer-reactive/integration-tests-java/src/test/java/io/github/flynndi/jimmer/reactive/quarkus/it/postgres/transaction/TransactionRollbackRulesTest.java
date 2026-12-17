package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.transaction;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.onContext;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.safeContext;
import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.quarkus.transaction.annotations.Rollback;
import io.smallrye.mutiny.Uni;

@QuarkusTest
@TestProfile(TransactionRowsTestSupport.Strict.class)
class TransactionRollbackRulesTest extends TransactionRowsTestSupport {
    @Inject
    Rules rules;

    @Rollback(false)
    static final class CheckedFailure extends IOException {
    }

    @Alternative
    @ApplicationScoped
    public static class Rules {
        @Inject
        MutinyJSqlClient sql;

        @Transactional
        public Uni<Void> useExceptionRule(long id, IOException failure) {
            return writeThenFail(id, failure);
        }

        @Transactional(rollbackOn = IOException.class)
        public Uni<Void> rollBackChecked(long id, IOException failure) {
            return writeThenFail(id, failure);
        }

        @Transactional(rollbackOn = RuntimeException.class, dontRollbackOn = IllegalStateException.class)
        public Uni<Void> applyRuntimeRules(long id, RuntimeException failure) {
            return writeThenFail(id, failure);
        }

        private Uni<Void> writeThenFail(long id, Exception failure) {
            return insert(sql, id).chain(() -> Uni.createFrom().failure(failure));
        }
    }

    @Test
    void rollbackOnOverridesTheCheckedExceptionsCommitRule() throws Exception {
        var failure = new CheckedFailure();
        assertFailsWith(failure, () -> rules.useExceptionRule(1, failure));
        assertEquals(List.of(1L), ids());

        assertFailsWith(failure, () -> rules.rollBackChecked(2, failure));
        assertEquals(List.of(1L), ids());
    }

    @Test
    void dontRollbackOnCommitsEvenWhenRollbackOnAlsoMatches() throws Exception {
        var rollback = new IllegalArgumentException("roll back");
        assertFailsWith(rollback, () -> rules.applyRuntimeRules(1, rollback));
        assertEquals(List.of(), ids());

        var commit = new IllegalStateException("commit");
        assertFailsWith(commit, () -> rules.applyRuntimeRules(2, commit));
        assertEquals(List.of(2L), ids());
    }

    private void assertFailsWith(Throwable failure, Supplier<Uni<Void>> call) {
        var result = onContext(safeContext(vertx), call);
        assertSame(failure, assertThrows(ExecutionException.class, () -> await(result)).getCause());
    }
}
