package io.github.flynndi.jimmer.reactive.r2dbc;

import org.babyfish.jimmer.sql.dialect.SqlServerDialect;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;

class SqlServerContractTest extends R2dbcContractTestSupport {
    SqlServerContractTest() {
        super(NativeDatabases.SQL_SERVER, new SqlServerDialect());
    }
}
