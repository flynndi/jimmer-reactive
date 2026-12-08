package io.github.flynndi.jimmer.reactive.impl;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.sql.JSqlClient;
import org.babyfish.jimmer.sql.runtime.ConnectionManager;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.Executor;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import java.sql.Connection;
import java.util.function.Function;

final class QueryClients {

    private QueryClients() {}

    static JSqlClient.Builder newBuilder() {
        return JSqlClient.newBuilder()
                .setConnectionManager(RejectJdbc.INSTANCE)
                .setExecutor(RejectJdbc.INSTANCE)
                .setJsonCodec(new DeferredJsonCodec());
    }

    // The internal client supplies metadata and renders SQL, even when JDBC is on the classpath.
    private enum RejectJdbc implements ConnectionManager, Executor {
        INSTANCE;

        private static UnsupportedOperationException disabled() {
            return new UnsupportedOperationException("JDBC execution is disabled for reactive queries");
        }

        @Override
        public <R> R execute(@Nullable Connection con, Function<Connection, R> block) {
            throw disabled();
        }

        @Override
        public ConnectionScope open(@Nullable Connection con) {
            // Streaming prepares a statement directly on the returned connection.
            throw disabled();
        }

        @Override
        public <R> R execute(Args<R> args) {
            throw disabled();
        }

        @Override
        public BatchContext executeBatch(
                Connection con, String sql, @Nullable ImmutableProp generatedIdProp,
                ExecutionPurpose purpose, JSqlClientImplementor sqlClient, boolean translate
        ) {
            throw disabled();
        }
    }
}
