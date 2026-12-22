package io.github.flynndi.jimmer.reactive.r2dbc.mysql;

import java.util.function.Predicate;

import org.junit.jupiter.api.TestReporter;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import io.asyncer.r2dbc.mysql.MySqlConnectionFactoryProvider;
import io.github.flynndi.jimmer.reactive.r2dbc.MySqlFetchSizeProbe;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.r2dbc.spi.ConnectionFactoryOptions;

class MySqlFetchSizeTest {

    @ParameterizedTest(name = "serverPrepare={0}, bound={1}, cursor={2}")
    @CsvSource({ "false,false,false", "false,true,false", "true,false,false", "true,true,true", "predicate,false,true" })
    void measuresActualFetchCommandsAndDrain(String mode, boolean bind, boolean cursor, TestReporter report)
            throws Exception {
        Object prepare = mode.equals("predicate") ? (Predicate<String>) sql -> sql.startsWith("with") : Boolean.valueOf(mode);
        var options = ConnectionFactoryOptions.parse("r2dbc:" + NativeDatabases.MYSQL).mutate()
                .option(MySqlConnectionFactoryProvider.USE_SERVER_PREPARE_STATEMENT, prepare).build();
        MySqlFetchSizeProbe.measure(options, bind, cursor, cursor, report);
    }
}
