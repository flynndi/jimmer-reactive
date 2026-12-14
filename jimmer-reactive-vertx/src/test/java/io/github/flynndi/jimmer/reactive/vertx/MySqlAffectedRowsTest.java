package io.github.flynndi.jimmer.reactive.vertx;

import io.vertx.mysqlclient.MySQLConnectOptions;

/** The same saves must return the same IDs even when MySQL reports only changed rows. */
class MySqlAffectedRowsTest extends MySqlBookTest {

    @Override
    MySQLConnectOptions connectOptions() {
        return super.connectOptions().setUseAffectedRows(true);
    }

    @Override
    public int unchangedRows() {
        return 0;
    }
}
