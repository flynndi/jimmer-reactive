package io.github.flynndi.jimmer.reactive.r2dbc;

import static io.github.flynndi.jimmer.reactive.r2dbc.R2dbcTestSupport.await;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.junit.jupiter.api.TestReporter;

import io.github.flynndi.jimmer.reactive.testing.MySqlDemand;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactoryOptions;
import reactor.core.publisher.Mono;

public final class MySqlFetchSizeProbe {

    public static void measure(ConnectionFactoryOptions options, boolean bind, boolean prepared, boolean cursor,
            TestReporter report) throws Exception {
        var raw = await(Mono.from(ConnectionFactories.get(options).create()).toFuture());
        try (AutoCloseable close = () -> await(Mono.from(raw.close()).toFuture())) {
            var db = new R2dbcReactiveConnection(raw);
            await(Mono.from(raw.beginTransaction()).toFuture());
            try (AutoCloseable rollback = () -> await(Mono.from(raw.rollbackTransaction()).toFuture())) {
                var before = MySqlDemand.status(db);
                try (var query = new PausedQuery(db, MySqlDemand.sql(bind), bind)) {
                    query.read(2);
                    query.read(1);
                }
                var delta = MySqlDemand.status(db).since(before);
                report.publishEntry("traffic through cancellation", delta.toString());
                assertEquals(prepared ? 1 : 0, delta.executes(), delta::toString);
                if (cursor)
                    assertTrue(delta.fetches() >= MySqlDemand.ROWS / PausedQuery.BATCH, delta::toString);
                else
                    assertEquals(0, delta.fetches(), delta::toString);
                assertTrue(delta.bytes() >= MySqlDemand.ROWS * MySqlDemand.WIDTH, delta::toString);
                assertTrue(db.isTransactionActive());
            }
            assertEquals(1, await(db.select("select 1", List.of())).rows().size());
        }
    }

    private MySqlFetchSizeProbe() {
    }
}
