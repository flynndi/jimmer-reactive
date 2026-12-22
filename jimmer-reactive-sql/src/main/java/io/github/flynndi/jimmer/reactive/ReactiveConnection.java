package io.github.flynndi.jimmer.reactive;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.Flow;
import java.util.function.Supplier;

import org.babyfish.jimmer.sql.dialect.Dialect;
import org.jspecify.annotations.Nullable;

/**
 * A single reactive database connection. Its owner controls the transaction
 * and the lifetime of the connection.
 */
public interface ReactiveConnection {

    CompletionStage<ReactiveResultSet> select(String sql, List<@Nullable Object> args);

    /**
     * Call onSubscribe once and wait for positive demand before issuing SQL. Signal EOF or a read error
     * to the subscriber. Complete the returned stage only after driver cleanup, even on cancellation.
     * A setup or cleanup failure must fail the stage. The caller owns the connection and transaction.
     */
    default CompletionStage<Void> stream(String sql, List<@Nullable Object> args, int batchSize,
            Flow.Subscriber<? super ReactiveResultSet.Row> subscriber) {
        return java.util.concurrent.CompletableFuture.failedFuture(
                new UnsupportedOperationException("This connection does not support streaming queries"));
    }

    /**
     * Executor for resuming delivery after a batch of follow-up queries. Return null unless
     * this connection can execute those queries in the same transaction while a root stream
     * is paused, without draining or invalidating the cursor.
     */
    default @Nullable Executor streamBatchExecutor() {
        return null;
    }

    /**
     * Run a stream whose last batch may outlive the cursor. A transaction owner can cancel
     * the subscription and wait for the returned stage before releasing the connection.
     */
    default CompletionStage<Void> withStreamBatches(Flow.Subscription subscription,
            Supplier<CompletionStage<Void>> read) {
        return read.get();
    }

    /** Execute a command without RETURNING and report its database row count. */
    default CompletionStage<Integer> update(String sql, List<@Nullable Object> args) {
        return java.util.concurrent.CompletableFuture.failedFuture(
                new UnsupportedOperationException("This connection does not support update counts"));
    }

    /** Checked before a graph write that needs a driver-generated ID. */
    default boolean supportsGeneratedKeys() {
        return false;
    }

    /** Whether each batch input has its own ordered result set, including empty results. */
    default boolean supportsBatchReturning() {
        return false;
    }

    /** Execute a single-row INSERT once and return the raw, non-null key for the physical column. */
    default CompletionStage<Object> insertReturningKey(String sql, List<@Nullable Object> args, String column) {
        return java.util.concurrent.CompletableFuture.failedFuture(
                new UnsupportedOperationException("This connection does not support generated keys"));
    }

    /** Execute one statement per tuple and retain each tuple's own result set in parameter order. */
    default CompletionStage<List<ReactiveResultSet>> selectBatch(String sql, List<List<@Nullable Object>> rows) {
        return java.util.concurrent.CompletableFuture
                .failedFuture(new UnsupportedOperationException("Batch returning is unsupported"));
    }

    /** Reject a known dialect/driver mismatch before running any statement. */
    default void validateDialect(Dialect dialect) {
    }

    /** Translate bind markers for this driver before the executor observes the statement. */
    default String renderSql(String sql, List<Integer> variablePositions, int parameterCount) {
        return sql;
    }

    /**
     * Product reported by the driver, or null if the connection cannot identify the database.
     * Catalog validation and transactional cache operations require a known product.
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
