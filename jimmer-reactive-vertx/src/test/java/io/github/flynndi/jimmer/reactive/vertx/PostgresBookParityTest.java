package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.model.*;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.pgclient.spi.PgDriver;
import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.sql.JSqlClient;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class PostgresBookParityTest extends PostgresTestSupport {

    private static final String TITLE = "Jimmer's ? 响应式";
    private static final String CREATE = "create temporary table book (id bigint primary key, name text not null)";
    private static final String INSERT = "insert into pg_temp.book values " +
            "(2, 'Jimmer''s ? 响应式'), (1, 'Jimmer''s ? 响应式'), (3, 'Other')";
    private static final BookTable BOOK = BookTable.$;

    private record Scenario(String title, boolean withName) {}

    private static final List<Scenario> CASES = List.of(
            new Scenario(TITLE, true), new Scenario(TITLE, false), new Scenario("missing", true)
    );

    @Test
    void sameSqlBindingsAndLoadedFieldsAsJdbc(@TempDir Path dir) throws Exception {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("org.postgresql.util.PGobject"));
        Path reference = dir.resolve("jdbc.txt");
        var process = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("jimmer.test.jdbcClasspath"), getClass().getName(), reference.toString()
        ).inheritIO().start();
        try {
            assertTrue(process.waitFor(30, TimeUnit.SECONDS), "JDBC reference timed out");
            assertEquals(0, process.exitValue(), "JDBC reference failed");
        } finally {
            process.destroyForcibly();
        }

        await(pool.query(CREATE).execute());
        await(pool.query(INSERT).execute());
        List<String> trace = new ArrayList<>();
        var client = ReactiveSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Book.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool, PgDriver.INSTANCE))
                .setExecutor((connection, sql, bindings) -> {
                    trace.add(sql.replaceAll("\\$[0-9]+", "?"));
                    trace.add(bindings.toString());
                    return ReactiveExecutor.DEFAULT.select(connection, sql, bindings);
                })
                .build();
        for (var scenario : CASES) {
            var books = await(client.createQuery(BOOK)
                    .where(BOOK.name().eq(scenario.title), BOOK.id().gt(0L))
                    .orderBy(BOOK.id().asc())
                    .select(BOOK.fetch(BookFetcher.$.name(scenario.withName))).execute());
            trace.add(snapshot(scenario, books));
        }
        assertEquals(Files.readAllLines(reference), trace);
    }

    private static String snapshot(Scenario scenario, List<Book> books) {
        assertEquals(scenario.title.equals(TITLE) ? List.of(1L, 2L) : List.of(), books.stream().map(Book::id).toList());
        return books.stream().map(book -> {
            boolean loaded = ImmutableObjects.isLoaded(book, BookProps.NAME);
            assertEquals(scenario.withName, loaded);
            return book.id() + ":" + (loaded ? book.name() : "<unloaded>");
        }).toList().toString();
    }

    // Runs in a separate JVM with its own connection and session-local table.
    public static void main(String[] args) throws Exception {
        var pg = PgConnectOptions.fromUri(System.getenv("JIMMER_TEST_PG_URI"));
        String url = "jdbc:postgresql://" + pg.getHost() + ":" + pg.getPort() + "/" + pg.getDatabase();
        String password = System.getenv().getOrDefault("JIMMER_TEST_PG_PASSWORD", pg.getPassword());
        List<String> trace = new ArrayList<>();
        var client = JSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Book.class))
                .setDialect(new PostgresDialect())
                .setExecutor(new Executor() {
                    @Override
                    public <R> R execute(Args<R> args) {
                        trace.add(args.sql);
                        trace.add(args.variables.toString());
                        return DefaultExecutor.INSTANCE.execute(args);
                    }

                    @Override
                    public BatchContext executeBatch(Connection con, String sql, ImmutableProp prop,
                            ExecutionPurpose purpose, JSqlClientImplementor client, boolean translate) {
                        throw new AssertionError("Unexpected batch");
                    }
                }).build();
        try (var con = DriverManager.getConnection(url, pg.getUser(), password);
             var statement = con.createStatement()) {
            statement.execute(CREATE);
            statement.execute(INSERT);
            for (var scenario : CASES) {
                var books = client.createQuery(BOOK)
                        .where(BOOK.name().eq(scenario.title), BOOK.id().gt(0L))
                        .orderBy(BOOK.id().asc())
                        .select(BOOK.fetch(BookFetcher.$.name(scenario.withName))).execute(con);
                trace.add(snapshot(scenario, books));
            }
        }
        Files.write(Path.of(args[0]), trace);
    }
}
