// Jimmer Reactive: Validate Jimmer mappings against one asynchronous PostgreSQL catalog snapshot.
package io.github.flynndi.jimmer.reactive.runtime;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.meta.MetadataStrategy;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;

/** PostgreSQL-only entry point. Use {@link ReactiveDatabaseValidator} for other dialects. */
public final class PostgresDatabaseValidator {

    private PostgresDatabaseValidator() {
    }

    public static CompletionStage<Void> validate(ReactiveJSqlClient client, ReactiveConnection connection) {
        if (!(client instanceof ReactiveJSqlClientImplementor sql)) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("Expected a Jimmer reactive query runtime"));
        }
        return validate(sql.getEntityManager(), sql.getMicroServiceName(), sql.getMetadataStrategy(), connection);
    }

    public static CompletionStage<Void> validate(
            EntityManager entities, String microServiceName, MetadataStrategy strategy, ReactiveConnection connection) {
        if (!(strategy.getSqlTypeStrategy() instanceof PostgresDialect))
            return CompletableFuture.failedFuture(new UnsupportedOperationException(
                    "Database validation skipped: expected a PostgreSQL dialect, got " +
                            strategy.getSqlTypeStrategy().getClass().getName()));
        return ReactiveDatabaseValidator.validate(entities, microServiceName, strategy, connection);
    }
}
