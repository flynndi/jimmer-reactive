package io.github.flynndi.jimmer.reactive.quarkus.it;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import jakarta.inject.Inject;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.vertx.sqlclient.Pool;

abstract class BookTestSupport {
    @Inject
    ReactiveJSqlClient client;
    @Inject
    Pool pool;

    @BeforeEach
    void createBook() throws Exception {
        await(pool.query("""
                create temporary table jimmer_book as
                select 1::bigint as id, 'original'::text as name
                """).execute().toCompletionStage());
    }

    @AfterEach
    void dropBooks() throws Exception {
        await(pool.query("drop table if exists pg_temp.jimmer_book").execute().toCompletionStage());
    }

    static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }
}
