package io.github.flynndi.jimmer.reactive.spring.postgres.controller;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import io.github.flynndi.jimmer.reactive.spring.AbstractBookWebFluxTest;
import io.github.flynndi.jimmer.reactive.spring.AbstractPostgresWebFluxTest;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.example.BookApplication;
import io.github.flynndi.jimmer.reactive.spring.example.entity.BookTable;
import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

class BookWebFluxTest extends AbstractPostgresWebFluxTest {

    BookWebFluxTest() {
        super(BookApplication.class);
    }

    @RestController
    static class Feed {
        private final ReactorJSqlClient sql;
        private final DatabaseClient db;
        private final Sinks.Empty<Void> cancelled = Sinks.empty();

        Feed(ReactorJSqlClient sql, DatabaseClient db) {
            this.sql = sql;
            this.db = db;
        }

        @Transactional
        @GetMapping(value = "/feed", produces = MediaType.APPLICATION_NDJSON_VALUE)
        public Flux<Integer> editions() {
            var book = BookTable.$;
            var rows = sql.createQuery(book).where(book.id().ge(1L)).select(book.edition()).stream(8);
            return db.sql("insert into marker values (1)").then().thenMany(rows)
                    .doOnCancel(cancelled::tryEmitEmpty);
        }

        Mono<Void> cancelled() {
            return cancelled.asMono();
        }
    }

    @Test
    void ndjsonDisconnectRollsBackAndReleasesTheStreamingConnection() {
        var pool = new ConnectionPool(ConnectionPoolConfiguration.builder(factory).initialSize(0).maxSize(1).build());
        try (var app = AbstractBookWebFluxTest.application(BookApplication.class).sources(Feed.class)
                .initializers(ctx -> ctx.getBeanFactory().registerSingleton("connectionFactory", pool))
                .run("--spring.sql.init.mode=never")) {
            var session = DatabaseClient.create(pool).sql("select pg_backend_pid()").mapValue(Integer.class).one();
            int pid = await(session);
            await(db.sql("create table marker(id int)").then());
            await(db.sql("create sequence reads cache 1").then());
            // Only the first batch can finish while the observer holds the lock. Sequence calls survive rollback.
            await(db.sql("""
                    create view book as select i::bigint as id,
                        (case when i = 9 then (select nextval('reads') from pg_advisory_xact_lock(%d))
                              else nextval('reads') end)::int as edition
                    from generate_series(1, 100000) i where pg_backend_pid() = %d
                    """.formatted(pid, pid)).then());

            var http = AbstractBookWebFluxTest.client(app);
            var disconnect = Mono.fromCallable(() -> http.get().uri("/feed").exchange()
                    .expectStatus().isOk().expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_NDJSON)
                    .returnResult(Integer.class))
                    .subscribeOn(Schedulers.boundedElastic())
                    .flatMap(response -> response.getResponseBody().take(2).collectList())
                    .doOnNext(items -> assertEquals(List.of(1, 2), items))
                    .then(app.getBean(Feed.class).cancelled());
            await(tx.transactional(db.sql("select pg_advisory_xact_lock(" + pid + ")").then().then(disconnect)));

            // Reacquisition waits for the in-flight read, portal cleanup and Spring rollback.
            assertEquals(pid, await(session));
            assertEquals(0L, await(db.sql("select count(*) from marker").mapValue(Long.class).one()));
            long reads = await(db.sql("select last_value from reads").mapValue(Long.class).one());
            assertTrue(reads >= 8 && reads <= 16, "PostgreSQL evaluated " + reads + " rows");
        } finally {
            await(pool.disposeLater());
        }
    }
}
