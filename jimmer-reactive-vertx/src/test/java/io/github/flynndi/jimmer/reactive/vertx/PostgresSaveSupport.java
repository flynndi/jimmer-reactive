package io.github.flynndi.jimmer.reactive.vertx;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;
import io.vertx.core.Future;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlConnection;

abstract class PostgresSaveSupport extends PostgresTestSupport {

    private final String schema = "jr_save_" + UUID.randomUUID().toString().replace("-", "");
    final List<String> statements = new ArrayList<>();
    private boolean created;
    SqlConnection observer;

    @Override
    void configurePool(PgConnectOptions options, PoolOptions poolOptions) {
        // Even a replacement session must never resolve these names in public.
        options.addProperty("search_path", schema);
        poolOptions.setMaxSize(2);
    }

    @BeforeEach
    void createTables() throws Exception {
        // Hold this session throughout the test so the writer must use another one.
        observer = await(pool.getConnection());
        await(observer.query("create schema " + schema).execute());
        created = true;
        await(observer.query("""
                create table store (
                    id bigint generated always as identity (start with 101) primary key,
                    name text not null, website text default 'omitted'
                )
                """).execute());
        await(observer.query("""
                create table store_book (
                    id bigint generated always as identity (start with 501) primary key,
                    name text not null unique, store_id bigint not null references store
                )
                """).execute());
    }

    @AfterEach
    void dropTables() throws Exception {
        if (observer != null) {
            try {
                if (created) {
                    await(observer.query("drop schema " + schema + " cascade").execute());
                }
            } finally {
                await(observer.close());
            }
        }
    }

    ReactiveJSqlClient client(boolean required) {
        return clientBuilder(required).build();
    }

    ReactiveJSqlClient.Builder clientBuilder(boolean required) {
        return clientBuilder(required, Store.class, StoreBook.class);
    }

    ReactiveJSqlClient.Builder clientBuilder(boolean required, Class<?>... entities) {
        return ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(entities))
                .setDialect(new PostgresDialect())
                .setMutationTransactionRequired(required)
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setExecutor((connection, sql, args) -> {
                    statements.add(sql);
                    return ReactiveExecutor.DEFAULT.select(connection, sql, args);
                });
    }

    <R> R transaction(ReactiveJSqlClient client, Function<ReactiveJSqlClient, CompletionStage<R>> work) throws Exception {
        return await(pool.withTransaction(raw -> Future.fromCompletionStage(
                client.withConnection(new VertxReactiveConnection(raw), work))));
    }

    static StoreBook book(String name) {
        var store = StoreDraft.$.produce(d -> d.setName("new store"));
        return StoreBookDraft.$.produce(d -> d.setName(name).setStore(store));
    }
}
