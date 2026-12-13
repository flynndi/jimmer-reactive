package io.github.flynndi.jimmer.reactive.spring;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcPostgresDialect;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryOptions;
import io.r2dbc.spi.Option;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

abstract class PostgresTestSupport {

    ConnectionFactory factory;
    DatabaseClient db;
    TransactionalOperator tx;
    private String schema;

    @BeforeEach
    void createSchema() {
        String uri = System.getenv("JIMMER_TEST_PG_URI");
        boolean configured = uri != null && !uri.isBlank();
        if (!configured && Boolean.getBoolean("jimmer.test.requirePostgres")) {
            fail("-PrequirePostgres requires JIMMER_TEST_PG_URI");
        }
        assumeTrue(configured, "Set JIMMER_TEST_PG_URI to run PostgreSQL tests");
        String name = "jr_" + UUID.randomUUID().toString().replace("-", "");
        var options = ConnectionFactoryOptions.parse("r2dbc:" + uri).mutate()
                .option(Option.valueOf("currentSchema"), name);
        String password = System.getenv("JIMMER_TEST_PG_PASSWORD");
        if (password != null) {
            options.option(ConnectionFactoryOptions.PASSWORD, password);
        }
        factory = ConnectionFactories.get(options.build());
        db = DatabaseClient.create(factory);
        tx = TransactionalOperator.create(new R2dbcTransactionManager(factory));
        await(db.sql("create schema " + name).then());
        schema = name;
        await(db.sql("""
                create table sys_user(id bigint primary key, account text unique,
                    email text, area text, nick_name text, description text)
                """).then());
        await(db.sql("""
                create view tree_node as select 1::bigint as node_id, null::bigint as parent_id,
                    txid_current()::text || '/' || pg_backend_pid()::text as name
                """).then());
    }

    @AfterEach
    void dropSchema() {
        if (schema != null) {
            await(db.sql("drop schema " + schema + " cascade").then());
        }
    }

    static ReactorJSqlClient client(ConnectionFactory factory, boolean strict) {
        return client(factory, strict, R2dbcReactiveExecutor.INSTANCE);
    }

    static ReactorJSqlClient client(ConnectionFactory factory, boolean strict, ReactiveExecutor executor) {
        return ReactorJSqlClient.create(factory, clientBuilder(factory, SysUser.class, TreeNode.class)
                .setMutationTransactionRequired(strict)
                .setExecutor(executor)
                .build());
    }

    ReactiveJSqlClient.Builder clientBuilder(Class<?>... types) {
        return clientBuilder(factory, types);
    }

    private static ReactiveJSqlClient.Builder clientBuilder(ConnectionFactory factory, Class<?>... types) {
        return ReactiveJSqlClient.newBuilder()
                .setConnectionManager(R2dbcReactiveConnection.manager(factory))
                .setEntityManager(new EntityManager(types))
                .setDialect(new R2dbcPostgresDialect())
                .setExecutor(R2dbcReactiveExecutor.INSTANCE);
    }

    static SysUser user(long id) {
        return SysUserDraft.$.produce(draft -> draft.setId(id).setAccount("user" + id)
                .setEmail(id + "@example.org").setArea("test").setNickName("name" + id).setDescription("saved"));
    }

    static <T> T await(Mono<T> work) {
        return work.block(Duration.ofSeconds(15));
    }
}
