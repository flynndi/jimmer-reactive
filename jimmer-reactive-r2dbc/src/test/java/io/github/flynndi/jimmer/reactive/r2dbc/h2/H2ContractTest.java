package io.github.flynndi.jimmer.reactive.r2dbc.h2;

import org.babyfish.jimmer.sql.dialect.H2Dialect;

import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcContractTestSupport;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;

class H2ContractTest extends R2dbcContractTestSupport {
    H2ContractTest() {
        super(NativeDatabases.h2(), new H2Dialect());
    }
}
