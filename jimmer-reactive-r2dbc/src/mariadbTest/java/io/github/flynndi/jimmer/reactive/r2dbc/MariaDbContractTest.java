package io.github.flynndi.jimmer.reactive.r2dbc;

import org.babyfish.jimmer.sql.dialect.MariaDbDialect;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;

class MariaDbContractTest extends R2dbcContractTestSupport {
    MariaDbContractTest() {
        super(NativeDatabases.MARIADB, new MariaDbDialect());
    }
}
