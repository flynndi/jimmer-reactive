package io.github.flynndi.jimmer.reactive.spring.postgres;

import static io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator.TABLE_NAME;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.github.flynndi.jimmer.reactive.spring.SpringPostgresTestSupport;
import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import reactor.core.publisher.Mono;

// Cache log statements bypass the ORM executor. Trace the driver's queries, including writes affecting zero rows.
final class PostgresCacheTrace implements AutoCloseable {

    private final Logger logger = (Logger) LoggerFactory.getLogger("io.r2dbc.postgresql.QUERY");
    private final Level previous = logger.getLevel();
    private final ListAppender<ILoggingEvent> queries = new ListAppender<>();
    private final List<Connection> releases = new CopyOnWriteArrayList<>();
    final ConnectionPool pool;

    PostgresCacheTrace(ConnectionFactory factory) {
        pool = new ConnectionPool(ConnectionPoolConfiguration.builder(factory).initialSize(0).maxSize(1)
                .preRelease(c -> Mono.fromRunnable(() -> releases.add(c))).build());
        queries.list = new CopyOnWriteArrayList<>();
        queries.start();
        logger.addAppender(queries);
        logger.setLevel(Level.DEBUG);
    }

    void reset() {
        releases.clear();
        queries.list.clear();
    }

    void assertReleases(int count) {
        assertEquals(count, releases.size());
        releases.forEach(connection -> assertSame(releases.getFirst(), connection));
    }

    void assertRollbacks(long count) {
        assertEquals(count, queries.list.stream().map(ILoggingEvent::getFormattedMessage)
                .filter(sql -> sql.endsWith("ROLLBACK")).count());
    }

    List<String> logWrites() {
        return queries.list.stream().map(ILoggingEvent::getFormattedMessage)
                .filter(sql -> sql.contains("insert into " + TABLE_NAME) || sql.contains("delete from " + TABLE_NAME))
                .toList();
    }

    @Override
    public void close() {
        logger.setLevel(previous);
        logger.detachAppender(queries);
        queries.stop();
        SpringPostgresTestSupport.await(pool.disposeLater());
    }
}
