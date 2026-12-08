package io.github.flynndi.jimmer.reactive.vertx;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PostgresConnectionTest extends PostgresTestSupport {

    @Test
    void connectsToPostgres() throws Exception {
        var rows = await(pool.query("select 1").execute());
        assertEquals(1, rows.iterator().next().getInteger(0));
    }
}
