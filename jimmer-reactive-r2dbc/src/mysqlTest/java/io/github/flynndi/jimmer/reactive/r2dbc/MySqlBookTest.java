package io.github.flynndi.jimmer.reactive.r2dbc;

import org.babyfish.jimmer.sql.dialect.MySqlDialect;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;

class MySqlBookTest extends MySqlBookTestSupport {

    MySqlBookTest() {
        super(NativeDatabases.MYSQL, new MySqlDialect());
    }
}
