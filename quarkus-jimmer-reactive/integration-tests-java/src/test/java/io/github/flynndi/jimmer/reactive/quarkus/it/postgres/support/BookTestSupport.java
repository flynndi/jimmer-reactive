package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;

import jakarta.inject.Inject;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.vertx.sqlclient.Pool;

public abstract class BookTestSupport {
    @Inject
    protected ReactiveJSqlClient client;
    @Inject
    protected Pool pool;

    @BeforeEach
    protected void createBook() throws Exception {
        await(pool.query("""
                create temporary table jimmer_book as
                select 1::bigint as id, 'original'::text as name
                """).execute().toCompletionStage());
    }

    @AfterEach
    protected void dropBooks() throws Exception {
        await(pool.query("drop table if exists pg_temp.jimmer_book").execute().toCompletionStage());
    }
}
