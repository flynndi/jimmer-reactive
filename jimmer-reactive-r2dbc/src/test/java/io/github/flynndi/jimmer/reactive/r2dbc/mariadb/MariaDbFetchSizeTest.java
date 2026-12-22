package io.github.flynndi.jimmer.reactive.r2dbc.mariadb;

import org.junit.jupiter.api.TestReporter;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mariadb.r2dbc.MariadbConnectionFactoryProvider;

import io.github.flynndi.jimmer.reactive.r2dbc.MySqlFetchSizeProbe;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.r2dbc.spi.ConnectionFactoryOptions;

class MariaDbFetchSizeTest {

    @ParameterizedTest(name = "serverPrepare={0}, bound={1}")
    @CsvSource({ "false,false", "false,true", "true,false", "true,true" })
    void fetchSizeDoesNotActivateACursor(boolean server, boolean bind, TestReporter report) throws Exception {
        var options = ConnectionFactoryOptions.parse("r2dbc:" + NativeDatabases.MARIADB).mutate()
                .option(MariadbConnectionFactoryProvider.USE_SERVER_PREPARE, server)
                // Separate PREPARE and EXECUTE so post-cancel probes cannot race the combined decoder.
                .option(MariadbConnectionFactoryProvider.ALLOW_PIPELINING, !server).build();
        MySqlFetchSizeProbe.measure(options, bind, server && bind, false, report);
    }
}
