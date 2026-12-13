package io.github.flynndi.jimmer.reactive.vertx;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.net.URL;
import java.net.URLClassLoader;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.vertx.sqlclient.DatabaseException;
import io.vertx.sqlclient.SqlConnection;

class OptionalPostgresDriverTest {
    @Test
    void anotherDriverCanReport23505WithoutThePostgresExceptionClass() throws Exception {
        var adapter = VertxReactiveConnection.class;
        URL classes = adapter.getProtectionDomain().getCodeSource().getLocation();
        try (var loader = new URLClassLoader(new URL[] { classes }, adapter.getClassLoader()) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (name.startsWith("io.vertx.pgclient.")) {
                    throw new ClassNotFoundException(name);
                }
                if (!name.startsWith(adapter.getPackageName() + ".")) {
                    return super.loadClass(name, resolve);
                }
                Class<?> type = findLoadedClass(name);
                if (type == null) {
                    type = findClass(name);
                }
                if (resolve) {
                    resolveClass(type);
                }
                return type;
            }
        }) {
            assertThrows(ClassNotFoundException.class, () -> loader.loadClass("io.vertx.pgclient.PgException"));
            var sql = (SqlConnection) Proxy.newProxyInstance(adapter.getClassLoader(),
                    new Class<?>[] { SqlConnection.class }, (proxy, method, args) -> fail(method.getName()));
            var connection = (ReactiveConnection) loader.loadClass(adapter.getName())
                    .getConstructor(SqlConnection.class).newInstance(sql);
            var error = new DatabaseException("duplicate", 0, "23505") {
            };
            assertNull(connection.uniqueConstraintViolation(error));
        }
    }
}
