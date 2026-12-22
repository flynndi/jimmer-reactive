package io.github.flynndi.jimmer.reactive;

import java.util.List;
import java.util.concurrent.CompletionStage;

import org.jspecify.annotations.Nullable;

public class StubConnection implements ReactiveConnection {

    ReactiveExecutor onSelect = (connection, sql, args) -> {
        throw new AssertionError("Unexpected SQL: " + sql);
    };

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<@Nullable Object> args) {
        return onSelect.select(this, sql, args);
    }

    @Override
    public boolean isTransactionActive() {
        return false;
    }
}
