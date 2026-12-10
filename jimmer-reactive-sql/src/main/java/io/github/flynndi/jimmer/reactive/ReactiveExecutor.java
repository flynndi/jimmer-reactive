package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Executes on the supplied connection. Decorators can observe the SQL and its completion. */
@FunctionalInterface
public interface ReactiveExecutor {

    CompletionStage<ReactiveResultSet> select(
            ReactiveConnection connection, String sql, List<@Nullable Object> args
    );

    ReactiveExecutor DEFAULT = (connection, sql, args) -> {
        try {
            var bindings = args.stream().map(DbLiteral::unwrap).toList();
            return Objects.requireNonNull(connection.select(sql, bindings), "select returned no stage");
        } catch (Throwable failure) {
            return CompletableFuture.failedFuture(failure);
        }
    };
}
