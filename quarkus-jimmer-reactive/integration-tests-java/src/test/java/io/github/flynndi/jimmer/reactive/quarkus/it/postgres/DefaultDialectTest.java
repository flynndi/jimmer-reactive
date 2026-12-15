package io.github.flynndi.jimmer.reactive.quarkus.it.postgres;

import static org.junit.jupiter.api.Assertions.*;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.quarkus.it.BookTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.BookTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.quarkus.test.junit.QuarkusTest;

@QuarkusTest
class DefaultDialectTest extends BookTestSupport {
    @Test
    void usesVertxPostgresPaginationWithoutAJdbcDriver() throws Exception {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("org.postgresql.util.PGobject"));
        var runtime = assertInstanceOf(ReactiveJSqlClientImplementor.class, client);
        assertEquals(VertxPostgresDialect.class, runtime.getDialect().getClass());
        var rows = await(client.createQuery(BookTable.$).select(Expression.string().sql("current_query()"))
                .limit(1).execute());
        assertTrue(rows.getFirst().endsWith("limit $1"), rows::toString);
    }
}
