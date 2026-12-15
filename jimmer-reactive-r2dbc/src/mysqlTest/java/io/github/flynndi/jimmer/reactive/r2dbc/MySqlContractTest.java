package io.github.flynndi.jimmer.reactive.r2dbc;

import org.babyfish.jimmer.sql.dialect.MySqlDialect;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;

class MySqlContractTest extends R2dbcContractTestSupport {
    MySqlContractTest() {
        super(NativeDatabases.MYSQL, new MySqlDialect());
    }
}
