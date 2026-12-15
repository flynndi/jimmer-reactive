package io.github.flynndi.jimmer.reactive.vertx;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;

import org.junit.jupiter.api.Test;

import io.vertx.sqlclient.DatabaseException;
import io.vertx.sqlclient.SqlConnection;

class OptionalPostgresDriverTest {
    @Test
    void anotherDriverCanReport23505WithoutThePostgresExceptionClass() {
        var loader = VertxReactiveConnection.class.getClassLoader();
        assertThrows(ClassNotFoundException.class, () -> loader.loadClass("io.vertx.pgclient.PgException"));
        var sql = (SqlConnection) Proxy.newProxyInstance(loader,
                new Class<?>[] { SqlConnection.class }, (proxy, method, args) -> fail(method.getName()));
        var error = new DatabaseException("duplicate", 0, "23505") {
        };
        assertNull(new VertxReactiveConnection(sql).uniqueConstraintViolation(error));
    }
}
