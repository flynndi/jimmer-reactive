package io.github.flynndi.jimmer.reactive.vertx;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.association.meta.AssociationType;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.runtime.ParameterMarkers;

class ReactiveAssociationsTest implements ReactiveConnection {

    private static final UUID BOOK = new UUID(0, 1);
    private static final UUID AUTHOR = new UUID(0, 7);

    private final List<String> sql = new ArrayList<>();
    private final List<List<Object>> bindings = new ArrayList<>();
    private int acquired;
    private int released;
    private CompletableFuture<Integer> pending;

    private final ReactiveJSqlClient client = client(new PostgresDialect());

    private ReactiveJSqlClient client(PostgresDialect dialect) {
        return ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Book.class, BookStore.class, Author.class, Country.class))
                .setDialect(dialect)
                .setConnectionManager(ReactiveConnectionManager.of(
                        () -> {
                            acquired++;
                            return completedFuture(this);
                        },
                        connection -> {
                            assertTrue(pending == null || pending.isDone());
                            released++;
                            return completedFuture(null);
                        }))
                .build();
    }

    @Test
    void validatesTheWholeInputBeforeBorrowingAConnection() {
        assertThrows(IllegalArgumentException.class, () -> client.getAssociations(BookProps.STORE));
        var links = client.getAssociations(BookProps.AUTHORS);
        assertThrows(IllegalArgumentException.class, () -> links.saveCommand(List.of(BOOK), AUTHOR));
        assertThrows(IllegalArgumentException.class, () -> links.insert(BOOK, 7L));
        assertThrows(IllegalArgumentException.class, () -> links.deleteCommand(BOOK, List.of(AUTHOR)));
        assertThrows(IllegalArgumentException.class, () -> links.saveAllCommand(List.of(
                new Tuple2<>(BOOK, AUTHOR), new Tuple2<>(BOOK, 8L))));
        assertThrows(IllegalArgumentException.class, () -> links.deleteAllCommand(List.of(BOOK, 2L), List.of(AUTHOR)));
        assertEquals(0, links.insertAll(List.of(), List.of(AUTHOR)).toCompletableFuture().resultNow());
        assertEquals(0, links.deleteAll(List.of(BOOK), List.of()).toCompletableFuture().resultNow());
        assertEquals(0, links.saveAll(List.of()).toCompletableFuture().resultNow());
        assertEquals(0, acquired);
        assertTrue(sql.isEmpty());
    }

    @Test
    void reverseAndMappedBySwapBothColumnsAndBindings() {
        var links = client.getAssociations(BookProps.AUTHORS.unwrap());
        var forward = links.saveCommand(BOOK, AUTHOR);
        var reverse = links.reverse().saveCommand(AUTHOR, BOOK);
        var inverse = client.getAssociations(AssociationType.of(AuthorProps.BOOKS)).saveCommand(AUTHOR, BOOK);
        assertEquals(0, acquired);
        for (var command : List.of(forward, reverse, inverse)) {
            var result = command.execute().toCompletableFuture();
            assertTrue(pending.complete(1));
            assertEquals(1, result.resultNow());
        }
        var insert = "insert into book_author_mapping(book_id, author_id) values($1, $2)";
        var reversed = "insert into book_author_mapping(author_id, book_id) values($1, $2)";
        assertEquals(List.of(insert, reversed, reversed), sql);
        assertEquals(List.of(List.of(BOOK, AUTHOR), List.of(AUTHOR, BOOK), List.of(AUTHOR, BOOK)), bindings);
    }

    @Test
    void splitsInsertBatchesByColumnCountAndMultiInsertSupport() {
        for (boolean multi : List.of(false, true)) {
            var dialect = new PostgresDialect() {
                @Override
                public int getMaxInListSize() {
                    return 4;
                }

                @Override
                public boolean isMultiInsertionSupported() {
                    return multi;
                }
            };
            var result = client(dialect).getAssociations(BookProps.AUTHORS)
                    .insertAll(List.of(BOOK), List.of(AUTHOR, new UUID(0, 8), new UUID(0, 9))).toCompletableFuture();
            for (int count : multi ? List.of(2, 1) : List.of(1, 1, 1)) {
                assertEquals(count * 2, bindings.getLast().size());
                assertTrue(pending.complete(count));
            }
            assertEquals(3, result.resultNow());
        }
    }

    @Test
    void evenAnEmptyCommandCannotOutliveTheBoundConnection() {
        var escaped = client.withConnection(this, bound -> completedFuture(
                bound.getAssociations(BookProps.AUTHORS).deleteAllCommand(List.of()))).toCompletableFuture().resultNow();
        assertInstanceOf(IllegalStateException.class, escaped.execute().toCompletableFuture().exceptionNow());
        assertTrue(sql.isEmpty());
        assertEquals(0, acquired);
    }

    @Test
    void cancellingReplacementDrainsTheDeleteWithoutIssuingAnInsert() {
        var result = client.getAssociations(BookProps.AUTHORS).replace(BOOK, AUTHOR).toCompletableFuture();
        assertEquals(1, sql.size());
        assertTrue(sql.getFirst().startsWith("delete from book_author_mapping"), sql::toString);
        assertTrue(result.cancel(false));
        assertEquals(0, released);
        assertTrue(pending.complete(1));
        assertEquals(1, sql.size());
        assertEquals(1, released);
        assertTrue(result.isCancelled());
    }

    @Override
    public String renderSql(String sql, List<Integer> positions, int count) {
        return ParameterMarkers.POSTGRES.render(sql, positions, count);
    }

    @Override
    public CompletionStage<Integer> update(String statement, List<Object> args) {
        sql.add(statement.toLowerCase(Locale.ROOT).replace(" (", "("));
        bindings.add(args);
        pending = new CompletableFuture<>();
        return pending;
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(String statement, List<Object> args) {
        return fail("Unexpected query: " + statement);
    }

    @Override
    public boolean isTransactionActive() {
        return true;
    }
}
