package io.github.flynndi.jimmer.reactive.vertx.postgresdriver;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import org.babyfish.jimmer.sql.dialect.H2Dialect;
import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.dialect.SqlServerDialect;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.VertxDriverTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.vertx.pgclient.spi.PgDriver;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.spi.DatabaseMetadata;

class PostgresParameterMarkersTest extends VertxDriverTestSupport {

    @Test
    void explicitDriverControlsMarkersWithoutReadingMetadata() {
        var raw = (SqlConnection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { SqlConnection.class }, (proxy, method, args) -> fail(method.toString()));
        var driver = new PgDriver() {
            @Override
            public int appendQueryPlaceholder(StringBuilder sql, int index, int current) {
                assertEquals(index, current);
                sql.append("@p").append(index);
                return index;
            }
        };
        var connection = new VertxReactiveConnection(raw, driver);
        assertEquals("select @p0::text, '?', @p1",
                connection.renderSql("select ?::text, '?', ?", List.of(14, 22), 2));
    }

    @Test
    void leavesUnknownValuesForTheDriverInsteadOfStringifyingThem() {
        var value = new Object();
        for (var name : List.of("PostgreSQL", "MySQL", "MariaDB", "Microsoft SQL Server", "Oracle")) {
            var db = new VertxReactiveConnection(wrapped(name));
            assertSame(value, tuple(db, List.of(value)).getValue(0));
        }
    }

    @Test
    void knownProductsUseTheDriverSpecificIndexBase() {
        var db = new VertxReactiveConnection(wrapped("Microsoft SQL Server"));
        String sql = "select ?::text, '?', ?";
        assertEquals("select @P1::text, '?', @P2", db.renderSql(sql, List.of(14, 22), 2));
        assertThrows(IllegalArgumentException.class, () -> db.renderSql(sql, List.of(14), 2));
        assertDoesNotThrow(() -> db.validateDialect(new SqlServerDialect()));
        assertThrows(IllegalArgumentException.class, () -> db.validateDialect(new MySqlDialect()));
        assertDoesNotThrow(() -> db.validateDialect(new MySqlDialect() {
        }));
        for (var name : List.of("MySQL", "MariaDB", "Oracle Database")) {
            var other = new VertxReactiveConnection(wrapped(name));
            assertEquals(sql, other.renderSql(sql, List.of(14, 22), 2));
            assertFalse(other.supportsGeneratedKeys());
        }
    }

    @Test
    void requiresExplicitDriverWhenMetadataIsMissingOrUnknown() {
        assertThrows(IllegalArgumentException.class,
                () -> new VertxReactiveConnection(wrapped(null)).validateDialect(new H2Dialect()));
        for (String name : new String[] { null, "unknown", "H2" }) {
            var db = new VertxReactiveConnection(wrapped(name));
            assertThrows(IllegalArgumentException.class, () -> db.validateDialect(new MySqlDialect()));
            var error = assertThrows(IllegalArgumentException.class, () -> db.renderSql("select ?", List.of(8), 1));
            assertTrue(error.getMessage().contains("Driver"));
        }
        var unsupported = new VertxReactiveConnection(wrapped("H2"), PgDriver.INSTANCE);
        assertThrows(IllegalArgumentException.class, () -> unsupported.validateDialect(new VertxPostgresDialect()));
        var pg = new VertxReactiveConnection(wrapped(null), PgDriver.INSTANCE);
        assertEquals("select $1", pg.renderSql("select ?", List.of(8), 1));
        assertNull(pg.databaseProductName());
        assertEquals(Instant.EPOCH.atOffset(ZoneOffset.UTC), tuple(pg, List.of(Instant.EPOCH)).getValue(0));
    }

    @Test
    void mariaDbSkipsPostgresConversionAndRequiresTheMySqlDriverForKeys() {
        var db = new VertxReactiveConnection(wrapped("MariaDB"));
        assertSame(Instant.EPOCH, tuple(db, List.of(Instant.EPOCH)).getValue(0));
        assertFalse(db.supportsGeneratedKeys());
        assertTrue(db.selectBatch("select ...", List.of()).toCompletableFuture().join().isEmpty());
    }

    private static SqlConnection wrapped(String name) {
        var loader = SqlConnection.class.getClassLoader();
        var metadata = name == null ? null
                : Proxy.newProxyInstance(loader,
                        new Class<?>[] { DatabaseMetadata.class }, (proxy, method, args) -> {
                            assertEquals("productName", method.getName());
                            return name;
                        });
        return (SqlConnection) Proxy.newProxyInstance(loader, new Class<?>[] { SqlConnection.class },
                (proxy, method, args) -> {
                    assertEquals("databaseMetadata", method.getName());
                    return metadata;
                });
    }
}
