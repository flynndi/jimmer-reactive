package io.github.flynndi.jimmer.reactive;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.jspecify.annotations.Nullable;

/** Executes on the supplied connection. Decorators can observe the SQL and its completion. */
@FunctionalInterface
public interface ReactiveExecutor {

    CompletionStage<ReactiveResultSet> select(
            ReactiveConnection connection, String sql, List<@Nullable Object> args);

    default CompletionStage<Integer> update(ReactiveConnection connection, String sql, List<@Nullable Object> args) {
        try {
            return Objects.requireNonNull(connection.update(sql, bindings(args)), "update returned no stage");
        } catch (Throwable failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    default CompletionStage<Object> insertReturningKey(
            ReactiveConnection connection, String sql, List<@Nullable Object> args, String column) {
        try {
            return Objects.requireNonNull(connection.insertReturningKey(sql, bindings(args), column),
                    "insertReturningKey returned no stage");
        } catch (Throwable failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private static List<@Nullable Object> bindings(List<@Nullable Object> args) {
        return args.stream().map(DbLiteral::unwrap).toList();
    }

    /** Separate driver results allow callers to correlate generated IDs with individual inputs. */
    default CompletionStage<List<ReactiveResultSet>> selectBatch(
            ReactiveConnection connection, String sql, List<List<Object>> rows) {
        try {
            var batch = rows.stream().map(ReactiveExecutor::bindings).toList();
            return Objects.requireNonNull(connection.selectBatch(sql, batch), "selectBatch returned no stage");
        } catch (Throwable failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    ReactiveExecutor DEFAULT = (connection, sql, args) -> {
        try {
            return Objects.requireNonNull(connection.select(sql, bindings(args)), "select returned no stage");
        } catch (Throwable failure) {
            return CompletableFuture.failedFuture(failure);
        }
    };
}
