package io.github.flynndi.jimmer.reactive.vertx.mysql;

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.vertx.mysqlclient.MySQLConnectOptions;

/** The same saves must return the same IDs even when MySQL reports only changed rows. */
class MySqlAffectedRowsTest extends MySqlBookTest {

    @Override
    protected MySQLConnectOptions connectOptions() {
        return MySQLConnectOptions.fromUri(NativeDatabases.MYSQL).setUseAffectedRows(true);
    }

    @Override
    public int unchangedRows() {
        return 0;
    }
}
