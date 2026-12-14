package io.github.flynndi.jimmer.reactive.r2dbc;

import org.junit.jupiter.api.Tag;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;

@Tag("postgres")
abstract class PostgresTestSupport extends R2dbcTestSupport {

    PostgresTestSupport() {
        super(NativeDatabases.POSTGRES, new R2dbcPostgresDialect());
    }
}
