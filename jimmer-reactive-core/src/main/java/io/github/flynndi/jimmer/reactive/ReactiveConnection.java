package io.github.flynndi.jimmer.reactive;

import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.concurrent.CompletionStage;

/**
 * A single reactive database connection. Its owner controls the transaction
 * and the lifetime of the connection.
 */
public interface ReactiveConnection {

    CompletionStage<ReactiveResultSet> select(String sql, List<@Nullable Object> args);

    /** Translate bind markers for this driver before the executor observes the statement. */
    default String renderSql(String sql, List<Integer> variablePositions, int parameterCount) {
        return sql;
    }

    boolean isTransactionActive();
}
