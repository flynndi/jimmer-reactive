package io.github.flynndi.jimmer.reactive.impl;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

import org.babyfish.jimmer.Draft;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.model.dto.BookNameView;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;

class QueryStreamProjectionTest implements ReactiveConnection {

    private final BookTable book = BookTable.$;
    private final BookStoreTable store = BookStoreTable.$;
    private final UUID id = UUID.randomUUID();
    private int acquired;
    private ReactiveResultSet.Row row;

    private record Statement(String sql, List<Object> args) {
    }

    private final List<Statement> selects = new ArrayList<>();
    private final List<Statement> streams = new ArrayList<>();
    private final ReactiveJSqlClient client = builder().build();

    private ReactiveJSqlClient.Builder builder() {
        return ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Book.class, BookStore.class, Author.class, Country.class))
                .setConnectionManager(ReactiveConnectionManager.of(() -> {
                    acquired++;
                    return completedFuture(this);
                }, ignored -> completedFuture(null)));
    }

    @Test
    void rejectsLocksBeforeBorrowingAndUnsupportedLookupsBeforeSql() throws Exception {
        var locked = client.createQuery(book).select(book.id()).forUpdate();
        assertInstanceOf(UnsupportedOperationException.class, read(locked).failure());
        assertEquals(0, acquired);
        var books = BookStoreFetcher.$.books(BookFetcher.$.name());
        var joined = BookFetcher.$.store(ReferenceFetchType.JOIN_ALWAYS, BookStoreFetcher.$.avgPrice());
        for (var query : List.of(client.createQuery(store).select(store.fetch(books)),
                client.createQuery(store).select(store.fetch(BookStoreFetcher.$.avgPrice())),
                client.createQuery(book).select(book.fetch(joined)))) {
            var sink = read(query);
            assertInstanceOf(UnsupportedOperationException.class, sink.failure());
            assertEquals(List.of("subscribe", "request 1", "error"), sink.events());
        }
        assertEquals(3, acquired);
        assertTrue(streams.isEmpty());
        assertTrue(selects.isEmpty());
    }

    @Test
    void acceptsIdViewsAndJoinsThatOnlyReadTheRootStatement() throws Exception {
        var storeId = UUID.randomUUID();
        var fields = BookFetcher.$.name().storeId();
        var entity = project(client.createQuery(book).select(book.fetch(fields)), id, "Jimmer", storeId);
        assertFalse(entity instanceof Draft);
        assertEquals(storeId, entity.storeId());
        var joined = BookFetcher.$.store(ReferenceFetchType.JOIN_ALWAYS, BookStoreFetcher.$.name());
        var withStore = project(client.createQuery(book).select(book.fetch(joined)), id, storeId, "Shop");
        assertEquals("Shop", withStore.store().name());
    }

    @Test
    void convertsEnumsAndViewsAndPreservesNullableTupleColumns() throws Exception {
        var author = AuthorTable.$;
        assertEquals(Gender.FEMALE, project(client.createQuery(author).select(author.gender()), "F"));
        var dto = project(client.createQuery(book).select(book.fetch(BookNameView.class)), id, "Jimmer");
        assertEquals("Jimmer", dto.getName());
        var tuple = project(client.createQuery(store).select(store.name(), store.website()), "Shop", null);
        assertEquals("Shop", tuple.get_1());
        assertNull(tuple.get_2());
    }

    @Test
    void reusesFiltersOrderingPagingAndBothBranchesOfMergedQueries() throws Exception {
        var filtered = builder().addFilters(new Filter<BookProps>() {
            @Override
            public void filter(FilterArgs<BookProps> args) {
                args.where(args.getTable().edition().eq(1));
            }
        }).build();
        var window = filtered.createQuery(book).where(book.name().ne("excluded"))
                .orderBy(book.name().desc()).select(book.fetch(BookFetcher.$.name())).limit(2, 1);
        assertEquals("B", project(window, id, "B").name());
        var sql = streams.getLast().sql();
        assertTrue(sql.contains("order by") && sql.contains("desc limit") && sql.contains("offset"), sql);

        var first = filtered.createQuery(book).where(book.name().eq("A")).select(book.name());
        var second = filtered.createQuery(book).where(book.name().eq("B")).select(book.name());
        project(first.union(second), "A");
        assertTrue(streams.getLast().sql().contains(" union "));
        project(first.unionAll(second), "A");
        assertTrue(streams.getLast().sql().contains(" union all "));
        assertEquals(List.of("A", 1, "B", 1), streams.getLast().args());
    }

    @Test
    void repeatedSubscriptionsExecuteAgainAndLeaveOtherTerminalsUnchanged() throws Exception {
        var query = client.createQuery(book).select(book.name());
        var rows = query.stream();
        for (String value : List.of("first", "second")) {
            row = index -> value;
            var sink = new ManualSubscriber<String>();
            rows.subscribe(sink);
            sink.request(1);
            assertEquals(List.of(value), sink.awaitItems(1, Duration.ZERO));
            assertEquals(1, sink.terminals());
        }
        assertEquals(2, streams.size());
        assertTrue(selects.isEmpty());
        assertEquals(List.of("second"), query.execute().toCompletableFuture().resultNow());
        assertEquals(1, selects.size());
        assertEquals("second", query.fetchOne().toCompletableFuture().resultNow());
        assertEquals(2, selects.size());
        row = index -> 1;
        var editions = client.createQuery(book).select(book.edition());
        assertEquals(List.of(1), editions.fetchPage(0, 1).toCompletableFuture().resultNow().getRows());
        assertEquals(4, selects.size());
        assertTrue(selects.get(2).sql().contains("count("));
        assertEquals(2, streams.size());
    }

    @Test
    void scalarNullFailsInsteadOfDroppingTheRow() throws Exception {
        row = index -> null;
        var query = client.createQuery(store).select(store.website());
        assertNull(query.execute().toCompletableFuture().resultNow().getFirst());
        var sink = read(query);
        assertEquals(List.of("subscribe", "request 1", "error"), sink.events());
        assertTrue(sink.failure().getMessage().toLowerCase(Locale.ROOT).contains("null"));
    }

    private <R> R project(ReactiveTypedRootQuery<R> query, Object... columns) throws Exception {
        row = index -> columns[index];
        var expected = query.execute().toCompletableFuture().resultNow();
        var sink = read(query);
        assertNull(sink.failure());
        assertEquals(List.of("subscribe", "request 1", "next", "complete"), sink.events());
        var items = sink.awaitItems(1, Duration.ZERO);
        assertEquals(expected, items);
        assertEquals(selects, streams);
        return items.getFirst();
    }

    private static <R> ManualSubscriber<R> read(ReactiveTypedRootQuery<R> query) throws InterruptedException {
        var sink = new ManualSubscriber<R>();
        query.stream(8).subscribe(new Flow.Subscriber<>() {
            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                sink.onSubscribe(subscription);
            }

            @Override
            public void onNext(R item) {
                assertThrows(IllegalStateException.class, Internal::currentDraftContext);
                sink.onNext(item);
            }

            @Override
            public void onError(Throwable failure) {
                sink.onError(failure);
            }

            @Override
            public void onComplete() {
                sink.onComplete();
            }
        });
        sink.request(1);
        return sink;
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
        selects.add(new Statement(sql, args));
        return completedFuture(new ReactiveResultSet(List.of(row)));
    }

    @Override
    public CompletionStage<Void> stream(String sql, List<Object> args, int batchSize,
            Flow.Subscriber<? super ReactiveResultSet.Row> subscriber) {
        streams.add(new Statement(sql, args));
        var closed = new CompletableFuture<Void>();
        subscriber.onSubscribe(new Flow.Subscription() {
            @Override
            public void request(long n) {
                subscriber.onNext(row);
                if (!closed.isDone()) {
                    subscriber.onComplete();
                    closed.complete(null);
                }
            }

            @Override
            public void cancel() {
                closed.complete(null);
            }
        });
        return closed;
    }

    @Override
    public boolean isTransactionActive() {
        return true;
    }
}
