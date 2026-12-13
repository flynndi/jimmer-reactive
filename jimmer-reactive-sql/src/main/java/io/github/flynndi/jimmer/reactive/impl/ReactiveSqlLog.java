package io.github.flynndi.jimmer.reactive.impl;

import java.util.List;

import org.babyfish.jimmer.sql.runtime.ExecutorContext;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;

/** Keeps the application call site across asynchronous pool acquisition and follow-up statements. */
record ReactiveSqlLog(ReactiveJSqlClientImplementor client, List<StackTraceElement> caller) {

    private static final Logger LOGGER = LoggerFactory.getLogger(ReactiveExecutor.class);

    static @Nullable ReactiveSqlLog capture(ReactiveJSqlClientImplementor client, @Nullable ExecutorContext context) {
        if (!client.isSqlLoggingEnabled() || !LOGGER.isInfoEnabled()) {
            return null;
        }
        return new ReactiveSqlLog(client, context != null ? context.getMatchedElements() : List.of());
    }

    void statement(String sql, List<Integer> positions, List<Object> variables) {
        var message = new StringBuilder();
        append(message, sql, positions, variables);
        write(message);
    }

    void batch(String sql, List<Integer> positions, List<List<Object>> rows) {
        var message = new StringBuilder("Batch SQL (").append(rows.size()).append(" rows)");
        for (var variables : rows) {
            message.append('\n');
            append(message, sql, positions, variables);
        }
        write(message);
    }

    private void append(StringBuilder message, String sql, List<Integer> positions, List<Object> variables) {
        var formatter = client.getSqlFormatter();
        formatter.append(message, sql, variables, positions, client.getDialect());
        if (!formatter.isPretty() && !variables.isEmpty()) {
            message.append(", variables: ").append(variables);
        }
    }

    private void write(StringBuilder message) {
        for (var frame : caller) {
            message.append("\n    at ").append(frame);
        }
        LOGGER.info("{}", message);
    }
}
