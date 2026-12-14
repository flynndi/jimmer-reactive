package io.github.flynndi.jimmer.reactive.impl;

import static java.util.concurrent.CompletableFuture.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserProps;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;

class SaveErrorsTest implements ReactiveConnection, ReactiveConnection.Savepoint {

    private final List<String> calls = new ArrayList<>();
    private final RuntimeException write = new IllegalStateException("write");
    private final RuntimeException cleanup = new IllegalStateException("cleanup");
    private String failAt;
    private boolean active = true;

    @Test
    void aUsableTransactionCanInvestigateWithoutASavepoint() {
        var error = assertInstanceOf(SaveException.NotUnique.class, conflict(new MySqlDialect()));
        assertTrue(error.isMatched(SysUserProps.ACCOUNT));
        assertSame(write, error.getCause().getCause());
        assertEquals(List.of("select"), calls);
    }

    @Test
    void neverInvestigatesOutsideATransaction() {
        active = false;
        assertSame(write, conflict(new MySqlDialect()).getCause());
        assertTrue(calls.isEmpty());
    }

    @Test
    void failedRollbackPreventsInvestigation() {
        failAt = "rollback";
        assertCleanupFailure();
        assertEquals(List.of("savepoint", "rollback"), calls);
    }

    @Test
    void releaseFailureRetainsTheOriginalDriverError() {
        failAt = "release";
        assertCleanupFailure();
        assertEquals(List.of("savepoint", "rollback", "select", "release"), calls);
    }

    private void assertCleanupFailure() {
        var error = assertInstanceOf(UniqueConstraintViolation.class, conflict(new PostgresDialect()));
        assertSame(write, error.getCause());
        assertArrayEquals(new Throwable[] { cleanup }, error.getSuppressed());
    }

    private Throwable conflict(Dialect dialect) {
        var client = new ReactiveJSqlClientBuilder().setDialect(dialect).setEntityManager(new EntityManager(SysUser.class))
                .setConnectionManager(ReactiveConnectionManager.of(() -> fail(), c -> fail())).build();
        var entity = SysUserDraft.$.produce(d -> d.setAccount("taken"));
        var statements = new StatementExecution(this, ReactiveExecutor.DEFAULT, () -> false, null, null);
        return SaveErrors.execute(statements, client, (ImmutableSpi) entity, SaveMode.INSERT_ONLY, true,
                () -> failedFuture(write)).toCompletableFuture().exceptionNow();
    }

    @Override
    public boolean isTransactionActive() {
        return active;
    }

    @Override
    public UniqueConstraintViolation uniqueConstraintViolation(Throwable failure) {
        return new UniqueConstraintViolation("test", "unique_account", null, "SYS_USER", failure);
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
        calls.add("select");
        return completedFuture(new ReactiveResultSet(List.of(index -> 0)));
    }

    @Override
    public CompletionStage<Savepoint> createSavepoint() {
        calls.add("savepoint");
        return completedFuture(this);
    }

    @Override
    public CompletionStage<Void> rollback() {
        calls.add("rollback");
        return "rollback".equals(failAt) ? failedFuture(cleanup) : completedFuture(null);
    }

    @Override
    public CompletionStage<Void> release() {
        calls.add("release");
        return "release".equals(failAt) ? failedFuture(cleanup) : completedFuture(null);
    }
}
