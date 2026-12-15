package io.github.flynndi.jimmer.reactive.r2dbc.postgres;

import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcPostgresDialect;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcTestSupport;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;

abstract class PostgresTestSupport extends R2dbcTestSupport {

    PostgresTestSupport() {
        super(NativeDatabases.POSTGRES, new R2dbcPostgresDialect());
    }
}
