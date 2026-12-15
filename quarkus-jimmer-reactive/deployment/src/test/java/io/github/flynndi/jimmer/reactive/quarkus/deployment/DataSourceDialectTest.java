package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Optional;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.ast.impl.query.ForUpdate;
import org.babyfish.jimmer.sql.ast.impl.render.BatchSqlBuilder;
import org.babyfish.jimmer.sql.ast.query.LockMode;
import org.babyfish.jimmer.sql.ast.query.LockWait;
import org.babyfish.jimmer.sql.dialect.*;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.arc.deployment.SyntheticBeanBuildItem;
import io.quarkus.builder.BuildContext;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.reactive.datasource.deployment.ReactiveDataSourceBuildUtil;
import io.quarkus.reactive.datasource.runtime.ReactiveDataSourceUtil;
import io.quarkus.reactive.datasource.spi.ReactiveDataSourceBuildItem;
import io.quarkus.test.QuarkusExtensionTest;
import io.vertx.sqlclient.Pool;

class DataSourceDialectTest {
    @RegisterExtension
    static final QuarkusExtensionTest app = new QuarkusExtensionTest()
            .addBuildChainCustomizer(chain -> chain.addBuildStep(context -> {
                source(context, DataSourceUtil.DEFAULT_DATASOURCE_NAME, "pg", null, false);
                source(context, "modern", "mysql", "5.7", false);
                source(context, "legacy", "mysql", "5.7", true);
                source(context, "baseline", "mariadb", "10.6", false);
                source(context, "maria", "mariadb", "10.6.12", true);
                source(context, "unknown", "mariadb", "invalid", true);
                source(context, "ms", "mssql", null, false);
                source(context, "alias", "Microsoft SQL Server", null, false);
                source(context, "oracle", "oracle", null, false);
                source(context, "unsupported", "db2", null, false);
                context.produce(new ReactiveDataSourceBuildItem("missing", "mysql", false, Optional.empty(), false));
            }).produces(ReactiveDataSourceBuildItem.class).produces(SyntheticBeanBuildItem.class).build());

    private static void source(BuildContext context, String name, String kind, String version, boolean explicit) {
        context.produce(new ReactiveDataSourceBuildItem(name, kind, DataSourceUtil.isDefault(name),
                Optional.ofNullable(version), explicit));
        context.produce(SyntheticBeanBuildItem.configure(Pool.class)
                .addQualifier(ReactiveDataSourceBuildUtil.qualifier(name))
                .scope(ApplicationScoped.class)
                .creator(g -> g.createMethod().throw_(IllegalStateException.class, "Dialect selection accessed the pool"))
                .done());
    }

    @Inject
    @Any
    InjectableInstance<ReactiveJSqlClient> clients;

    @Inject
    @Any
    Instance<MutinyJSqlClient> mutiny;

    @Test
    void selectsOnlySupportedClientsWithoutAccessingTheirPools() {
        assertInstanceOf(PostgresDialect.class, client(DataSourceUtil.DEFAULT_DATASOURCE_NAME).getDialect());
        assertEquals(MySqlDialect.class, client("modern").getDialect().getClass());
        assertEquals(MySql5Dialect.class, client("legacy").getDialect().getClass());
        assertEquals(SqlServerDialect.class, client("ms").getDialect().getClass());
        assertEquals(SqlServerDialect.class, client("alias").getDialect().getClass());
        assertEquals(OracleDialect.class, client("oracle").getDialect().getClass());
        var unsupported = ReactiveDataSourceUtil.qualifier("unsupported");
        assertTrue(clients.select(unsupported).isUnsatisfied());
        assertTrue(mutiny.select(unsupported).isUnsatisfied());
    }

    @Test
    void disabledCachesKeepTheQuarkusDataSourceNames() {
        var name = DataSourceUtil.DEFAULT_DATASOURCE_NAME;
        assertEquals(name, client(name).getCaches().getDataSource());
        assertEquals("modern", client("modern").getCaches().getDataSource());
    }

    @Test
    void missingPoolOnlyDeactivatesItsOwnClient() {
        var missing = clients.select(ReactiveDataSourceUtil.qualifier("missing"));
        var state = missing.getHandle().getBean().checkActive();
        assertFalse(state.value());
        assertTrue(state.inactiveReason().contains("missing"));
        assertInstanceOf(MySqlDialect.class, client("modern").getDialect());
    }

    @Test
    void onlyAnExplicitMariaDbVersionEnablesSkipLocked() {
        assertEquals(" for update skip locked", lock("maria"));
        assertThrows(IllegalArgumentException.class, () -> lock("baseline"));
        assertThrows(IllegalArgumentException.class, () -> lock("unknown"));
    }

    private String lock(String name) {
        var client = client(name);
        var sql = new BatchSqlBuilder(client);
        assertInstanceOf(MariaDbDialect.class, client.getDialect())
                .renderForUpdate(sql, new ForUpdate(LockMode.UPDATE, LockWait.SKIP_LOCKED));
        return sql.build().get_1();
    }

    private ReactiveJSqlClientImplementor client(String name) {
        var qualifier = ReactiveDataSourceUtil.qualifier(name);
        assertTrue(mutiny.select(qualifier).isResolvable());
        return (ReactiveJSqlClientImplementor) clients.select(qualifier).get();
    }
}
