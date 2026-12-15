package io.github.flynndi.jimmer.reactive.spring;

import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.BeforeEach;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcPostgresDialect;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.r2dbc.spi.ConnectionFactory;

public abstract class PostgresTestSupport extends SpringPostgresTestSupport {

    @BeforeEach
    protected void createTables() {
        await(db.sql("""
                create table sys_user(id bigint primary key, account text unique,
                    email text, area text, nick_name text, description text)
                """).then());
        await(db.sql("""
                create view tree_node as select 1::bigint as node_id, null::bigint as parent_id,
                    txid_current()::text || '/' || pg_backend_pid()::text as name
                """).then());
    }

    protected static ReactorJSqlClient client(ConnectionFactory factory, boolean strict) {
        return client(factory, strict, R2dbcReactiveExecutor.INSTANCE);
    }

    protected static ReactorJSqlClient client(ConnectionFactory factory, boolean strict, ReactiveExecutor executor) {
        return ReactorJSqlClient.create(factory, clientBuilder(factory, SysUser.class, TreeNode.class)
                .setMutationTransactionRequired(strict)
                .setExecutor(executor)
                .build());
    }

    protected ReactiveJSqlClient.Builder clientBuilder(Class<?>... types) {
        return clientBuilder(factory, types);
    }

    private static ReactiveJSqlClient.Builder clientBuilder(ConnectionFactory factory, Class<?>... types) {
        return ReactiveJSqlClient.newBuilder()
                .setConnectionManager(R2dbcReactiveConnection.manager(factory))
                .setEntityManager(new EntityManager(types))
                .setDialect(new R2dbcPostgresDialect())
                .setExecutor(R2dbcReactiveExecutor.INSTANCE);
    }

    protected static SysUser user(long id) {
        return SysUserDraft.$.produce(draft -> draft.setId(id).setAccount("user" + id)
                .setEmail(id + "@example.org").setArea("test").setNickName("name" + id).setDescription("saved"));
    }
}
