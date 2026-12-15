package io.github.flynndi.jimmer.reactive.r2dbc.oracle;

import org.babyfish.jimmer.sql.dialect.OracleDialect;

import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcContractTestSupport;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;

class OracleContractTest extends R2dbcContractTestSupport {
    OracleContractTest() {
        super(NativeDatabases.ORACLE_R2DBC, new OracleDialect());
    }
}
