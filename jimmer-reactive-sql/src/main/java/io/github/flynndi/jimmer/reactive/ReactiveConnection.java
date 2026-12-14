package io.github.flynndi.jimmer.reactive;

import java.util.List;
import java.util.concurrent.CompletionStage;

import org.jspecify.annotations.Nullable;

/**
 * A single reactive database connection. Its owner controls the transaction
 * and the lifetime of the connection.
 */
public interface ReactiveConnection {

    CompletionStage<ReactiveResultSet> select(String sql, List<@Nullable Object> args);

    /** Execute a command without RETURNING and report its database row count. */
    default CompletionStage<Integer> update(String sql, List<@Nullable Object> args) {
        return java.util.concurrent.CompletableFuture.failedFuture(
                new UnsupportedOperationException("This connection does not support update counts"));
    }

    /** Execute one statement per tuple and retain each tuple's own result set in parameter order. */
    default CompletionStage<List<ReactiveResultSet>> selectBatch(String sql, List<List<@Nullable Object>> rows) {
        return java.util.concurrent.CompletableFuture
                .failedFuture(new UnsupportedOperationException("Batch returning is unsupported"));
    }

    /** Translate bind markers for this driver before the executor observes the statement. */
    default String renderSql(String sql, List<Integer> variablePositions, int parameterCount) {
        return sql;
    }

    /**
     * Product reported by the driver, or null if the connection cannot identify the database.
     * PostgreSQL-specific catalog and cache operations require a known product.
     */
    default @Nullable String databaseProductName() {
        return null;
    }

    boolean isTransactionActive();

    /** Establish a savepoint inside the caller's transaction, or return null if unavailable. */
    default CompletionStage<@Nullable Savepoint> createSavepoint() {
        return java.util.concurrent.CompletableFuture.completedFuture(null);
    }

    interface Savepoint {
        CompletionStage<Void> rollback();

        CompletionStage<Void> release();
    }

    /** Supply the driver's structured unique-constraint diagnostics for a failed statement. */
    default @Nullable UniqueConstraintViolation uniqueConstraintViolation(Throwable failure) {
        return null;
    }
}
