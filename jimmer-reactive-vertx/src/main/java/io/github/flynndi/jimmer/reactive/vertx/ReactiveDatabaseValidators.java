// Jimmer Reactive: Validate Jimmer mappings using the caller's Vert.x connection.
package io.github.flynndi.jimmer.reactive.vertx;

import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.meta.MetadataStrategy;
import org.babyfish.jimmer.sql.runtime.EntityManager;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveDatabaseValidator;
import io.vertx.core.Future;
import io.vertx.sqlclient.SqlConnection;

/** Read-only validation. The caller owns the connection and its transaction. */
public final class ReactiveDatabaseValidators {

    private ReactiveDatabaseValidators() {
    }

    public static Future<Void> validate(ReactiveJSqlClient client, SqlConnection connection) {
        return future(ReactiveDatabaseValidator.validate(client, new VertxReactiveConnection(connection)));
    }

    public static Future<Void> validate(
            EntityManager entities, String microServiceName, MetadataStrategy strategy, SqlConnection connection) {
        return future(ReactiveDatabaseValidator.validate(
                entities, microServiceName, strategy, new VertxReactiveConnection(connection)));
    }

    // Future.cause() must still expose the validation exception directly.
    private static Future<Void> future(CompletionStage<Void> stage) {
        return Future.fromCompletionStage(stage).recover(error -> Future.failedFuture(
                error instanceof CompletionException && error.getCause() != null ? error.getCause() : error));
    }
}
