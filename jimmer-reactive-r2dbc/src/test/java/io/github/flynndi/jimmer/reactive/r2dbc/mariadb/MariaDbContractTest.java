package io.github.flynndi.jimmer.reactive.r2dbc.mariadb;

import org.babyfish.jimmer.sql.dialect.MariaDbDialect;

import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcContractTestSupport;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;

class MariaDbContractTest extends R2dbcContractTestSupport {
    MariaDbContractTest() {
        super(NativeDatabases.MARIADB, new MariaDbDialect());
    }
}
