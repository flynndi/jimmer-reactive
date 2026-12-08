package io.github.flynndi.jimmer.reactive.vertx;

import io.vertx.pgclient.PgConnectOptions;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

final class JdbcReference {

    private JdbcReference() {}

    static Path run(Class<?> test, Path dir) throws Exception {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("org.postgresql.util.PGobject"));
        Path reference = dir.resolve("jdbc.txt");
        var process = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("jimmer.test.jdbcClasspath"), test.getName(), reference.toString()
        ).inheritIO().start();
        try {
            assertTrue(process.waitFor(30, TimeUnit.SECONDS), "JDBC reference timed out");
            assertEquals(0, process.exitValue(), "JDBC reference failed");
        } finally {
            process.destroyForcibly();
        }
        return reference;
    }

    static Connection connect() throws SQLException {
        var pg = PgConnectOptions.fromUri(System.getenv("JIMMER_TEST_PG_URI"));
        String url = "jdbc:postgresql://" + pg.getHost() + ":" + pg.getPort() + "/" + pg.getDatabase();
        String password = System.getenv().getOrDefault("JIMMER_TEST_PG_PASSWORD", pg.getPassword());
        return DriverManager.getConnection(url, pg.getUser(), password);
    }
}
