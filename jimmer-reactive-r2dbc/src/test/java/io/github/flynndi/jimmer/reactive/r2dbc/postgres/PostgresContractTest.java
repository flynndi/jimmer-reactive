package io.github.flynndi.jimmer.reactive.r2dbc.postgres;

import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcContractTestSupport;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcPostgresDialect;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;

class PostgresContractTest extends R2dbcContractTestSupport {
    PostgresContractTest() {
        super(NativeDatabases.POSTGRES, new R2dbcPostgresDialect());
    }
}
