// Jimmer Reactive: Validate Jimmer mappings against one asynchronous PostgreSQL catalog snapshot.
package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.runtime.PostgresDatabaseValidator;
import io.vertx.core.Future;
import io.vertx.sqlclient.SqlConnection;
import org.babyfish.jimmer.sql.meta.MetadataStrategy;
import org.babyfish.jimmer.sql.runtime.EntityManager;

import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

/** Read-only validation. The caller owns the connection and its transaction. */
public final class ReactiveDatabaseValidators {

    private ReactiveDatabaseValidators() {}

    public static Future<Void> validate(ReactiveJSqlClient client, SqlConnection connection) {
        return future(PostgresDatabaseValidator.validate(client, new VertxReactiveConnection(connection)));
    }

    public static Future<Void> validate(
            EntityManager entities, String microServiceName, MetadataStrategy strategy, SqlConnection connection
    ) {
        return future(PostgresDatabaseValidator.validate(
                entities, microServiceName, strategy, new VertxReactiveConnection(connection)
        ));
    }

    // Future.cause() must still expose the validation exception directly.
    private static Future<Void> future(CompletionStage<Void> stage) {
        return Future.fromCompletionStage(stage).recover(error -> Future.failedFuture(
                error instanceof CompletionException && error.getCause() != null ? error.getCause() : error
        ));
    }
}
