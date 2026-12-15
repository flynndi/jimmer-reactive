package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.table.AssociationTable;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.model.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.vertx.pgclient.PgException;
import io.vertx.sqlclient.Tuple;

class PostgresAssociationsTest extends PostgresSaveSupport {

    private static final UUID B1 = new UUID(0, 1), B2 = new UUID(0, 2);
    private static final UUID A7 = new UUID(0, 7), A8 = new UUID(0, 8), A9 = new UUID(0, 9);
    private static final UUID MISSING = new UUID(0, 10);

    private final List<Integer> completedUpdates = new ArrayList<>();
    private ReactiveJSqlClient client;
    private ReactiveAssociations links;

    @BeforeEach
    void createMapping() throws Exception {
        await(observer.query("""
                create table book(id uuid primary key, name text);
                create table author(id uuid primary key, first_name text);
                create table book_author_mapping(
                    book_id uuid references book,
                    author_id uuid references author,
                    primary key(book_id, author_id)
                )
                """).execute());
        await(observer.preparedQuery("insert into book values ($1, 'One'), ($2, 'Two')").execute(Tuple.of(B1, B2)));
        await(observer.preparedQuery("insert into author values ($1, 'A'), ($2, 'B'), ($3, 'C')")
                .execute(Tuple.of(A7, A8, A9)));
        client = clientBuilder(false, Book.class, BookStore.class, Author.class, Country.class)
                .setDefaultBatchSize(2)
                .setExecutor(new ReactiveExecutor() {
                    @Override
                    public CompletionStage<ReactiveResultSet> select(ReactiveConnection con, String sql, List<Object> args) {
                        return DEFAULT.select(con, sql, args);
                    }

                    @Override
                    public CompletionStage<Integer> update(ReactiveConnection con, String sql, List<Object> args) {
                        return DEFAULT.update(con, sql, args).thenApply(count -> {
                            completedUpdates.add(count);
                            return count;
                        });
                    }
                }).build();
        links = client.getAssociations(BookProps.AUTHORS);
    }

    @Test
    void reverseAndMappedByWriteTheSameTableInTheCallersTransaction() throws Exception {
        var raw = await(pool.getConnection());
        try {
            var transaction = await(raw.begin());
            try {
                var connection = new VertxReactiveConnection(raw);
                assertEquals(1, await(client.<Integer> withConnection(connection,
                        bound -> bound.getAssociations(BookProps.AUTHORS).insert(B1, A7))));
                assertEquals(1, await(client.<Integer> withConnection(connection,
                        bound -> bound.getAssociations(AuthorProps.BOOKS).insert(A8, B2))));
                assertEquals(0, await(client.<Integer> withConnection(connection,
                        bound -> bound.getAssociations(BookProps.AUTHORS).reverse().insertIfAbsent(A8, B2))));
                assertTrue(rows().isEmpty());
            } finally {
                await(transaction.rollback());
            }
        } finally {
            await(raw.close());
        }
        assertTrue(rows().isEmpty());
    }

    @Test
    void ignoringPairConflictsDoesNotMaskForeignKeysOrMutateOtherCommands() throws Exception {
        var merge = links.ignoreConflict();
        var inherited = merge.saveCommand(B1, A7);
        var strict = inherited.ignoreConflict(false);
        assertEquals(1, await(links.insertIfAbsent(B1, A7)));
        assertEquals(0, await(links.insertIfAbsent(B1, A7)));
        assertEquals(0, await(inherited.execute()));
        assertEquals(0, await(strict.ignoreConflict(null).execute()));
        assertSqlState("23505", strict.execute());
        assertSqlState("23505", links.save(B1, A7));
        assertSqlState("23505", merge.insert(B1, A7));
        assertSqlState("23503", merge.save(B1, MISSING));
        await(observer.query("alter table book_author_mapping add unique(author_id)").execute());
        assertSqlState("23505", links.insertIfAbsent(B2, A7));
        assertEquals(List.of(pair(B1, A7)), rows());
    }

    @Test
    void cartesianAndExplicitPairsDeduplicateBeforeBatching() throws Exception {
        List<Tuple2<?, ?>> pairs = List.of(pair(B1, A7), pair(B2, A8), pair(B1, A7));
        assertEquals(2, await(links.saveAllCommand(pairs).execute()));
        assertEquals(List.of(pair(B1, A7), pair(B2, A8)), rows());
        assertEquals(0, await(links.insertAllIfAbsent(pairs)));
        assertEquals(2, await(links.deleteAll(List.of(B1, B2), List.of(A7, A8))));
        completedUpdates.clear();
        assertEquals(4, await(links.insertAll(List.of(B1, B2, B1), List.of(A7, A8, A7))));
        assertEquals(List.of(2, 2), completedUpdates);
        assertEquals(List.of(pair(B1, A7), pair(B1, A8), pair(B2, A7), pair(B2, A8)), rows());
        assertEquals(2, await(links.insertAllIfAbsent(List.of(B1, B2), List.of(A7, A9))));
    }

    @Test
    void aForeignKeyFailureInTheSecondBatchLeavesRollbackToTheCaller() throws Exception {
        var raw = await(pool.getConnection());
        try {
            var transaction = await(raw.begin());
            try {
                assertSqlState("23503", client.withConnection(new VertxReactiveConnection(raw),
                        bound -> bound.getAssociations(BookProps.AUTHORS).insertAll(List.of(
                                pair(B1, A7), pair(B2, A8), pair(B1, MISSING)))));
                assertEquals(List.of(2), completedUpdates);
                assertNotNull(raw.transaction());
            } finally {
                await(transaction.rollback());
            }
        } finally {
            await(raw.close());
        }
        assertTrue(rows().isEmpty());
    }

    @Test
    void deletingPairsPreservesCrossPairsAndBothEndpoints() throws Exception {
        await(links.insertAll(List.of(B1, B2), List.of(A7, A8)));
        var delete = links.deleteAllCommand(List.of(pair(B1, A7), pair(B2, A8), pair(B1, A7)));
        assertEquals(2, await(delete.execute()));
        assertEquals(0, await(delete.execute()));
        assertEquals(List.of(pair(B1, A8), pair(B2, A7)), rows());
        assertEquals(1, await(links.reverse().delete(A8, B1)));
        assertEquals(0, await(links.deleteCommand(B1, A8).execute()));
        assertEquals(1, await(links.deleteAll(List.of(B2, B2), List.of(A7, A7))));
        assertTrue(rows().isEmpty());
        assertEquals(2, await(observer.query("select id from book").execute()).size());
        assertEquals(3, await(observer.query("select id from author").execute()).size());
    }

    @Test
    void replacementOnlyRemovesMissingTargetsOfTheSpecifiedSources() throws Exception {
        await(links.insertAll(List.of(B1, B2), List.of(A7, A8)));
        assertEquals(2, await(links.replaceAll(List.of(B1), List.of(A8, A9))));
        assertEquals(List.of(pair(B1, A8), pair(B1, A9), pair(B2, A7), pair(B2, A8)), rows());
        assertEquals(0, await(links.replaceAll(List.of(pair(B1, A8), pair(B1, A9)))));
        var replace = links.ignoreConflict().deleteUnnecessary().saveCommand(B1, A9);
        var keep = replace.deleteUnnecessary(false);
        assertEquals(0, await(keep.execute()));
        assertEquals(1, await(replace.execute()));
        assertEquals(List.of(pair(B1, A9), pair(B2, A7), pair(B2, A8)), rows());
        assertEquals(2, await(links.reverse().replace(A7, B1)));
        assertEquals(List.of(pair(B1, A7), pair(B1, A9), pair(B2, A8)), rows());
    }

    @Test
    void replacementGroupsTargetsBySourceBeforeSplittingIntoBatches() throws Exception {
        await(links.insertAll(List.of(B1, B2), List.of(A7, A8, A9)));
        assertEquals(3, await(links.replaceAll(List.of(pair(B1, A8), pair(B2, A9), pair(B1, A7)))));
        assertEquals(List.of(pair(B1, A7), pair(B1, A8), pair(B2, A9)), rows());
    }

    @Test
    void associationRootsReadBothDirectionsAndEmptySources() throws Exception {
        await(links.insertAll(List.of(pair(B1, A7), pair(B1, A8))));
        var books = AssociationTable.of(BookTableEx.class, BookTableEx::authors);
        var authors = AssociationTable.of(AuthorTableEx.class, AuthorTableEx::books);
        assertEquals(List.of(new Tuple2<>(A7, "A"), new Tuple2<>(A8, "B")),
                await(client.createQuery(books).where(books.<UUID> sourceId().eq(B1))
                        .orderBy(books.target().firstName())
                        .select(books.<UUID> targetId(), books.target().firstName()).execute()));
        assertTrue(await(client.createQuery(books).where(books.<UUID> sourceId().eq(B2))
                .select(books.<UUID> targetId()).execute()).isEmpty());
        assertEquals(List.of(new Tuple2<>(B1, "One")),
                await(client.createQuery(authors).where(authors.<UUID> sourceId().eq(A8))
                        .select(authors.<UUID> targetId(), authors.target().name()).execute()));
    }

    @Test
    void insertSelectCopiesOnlyTheFilteredPairsAndRollsBackBothColumns() throws Exception {
        await(links.insertAll(List.of(pair(B1, A7), pair(B1, A8), pair(B1, A9))));
        var rollback = new IllegalStateException("rollback");
        var failure = assertThrows(ExecutionException.class, () -> transaction(client, bound -> {
            var mapping = AssociationTable.of(BookTableEx.class, BookTableEx::authors);
            var selected = bound.createBaseQuery(mapping)
                    .where(mapping.<UUID> sourceId().eq(B1), mapping.<UUID> targetId().ne(A9))
                    .addSelect(Expression.value(B2)).addSelect(mapping.<UUID> targetId()).asBaseTable();
            var target = AssociationTable.of(BookTableEx.class, BookTableEx::authors);
            var command = bound.createInsert(target, selected)
                    .set(target.sourceId(), selected.get_1())
                    .set(target.targetId(), selected.get_2())
                    .onConflictDoNothing(target.sourceId(), target.targetId());
            return command.execute().thenCompose(count -> {
                assertEquals(2, count);
                return command.execute();
            }).thenCompose(count -> {
                assertEquals(0, count);
                return bound.createQuery(target).where(target.<UUID> sourceId().eq(B2))
                        .orderBy(target.targetId()).select(target.<UUID> targetId()).execute();
            }).thenApply(ids -> {
                assertEquals(List.of(A7, A8), ids);
                throw rollback;
            });
        }));
        assertSame(rollback, failure.getCause());
        assertEquals(List.of(pair(B1, A7), pair(B1, A8), pair(B1, A9)), rows());
    }

    private static Tuple2<UUID, UUID> pair(UUID book, UUID author) {
        return new Tuple2<>(book, author);
    }

    private List<Tuple2<UUID, UUID>> rows() throws Exception {
        return await(observer.query("select book_id, author_id from book_author_mapping order by 1, 2")
                .execute()).stream().map(row -> pair(row.getUUID(0), row.getUUID(1))).toList();
    }

    private static void assertSqlState(String state, CompletionStage<Integer> update) {
        var error = assertThrows(ExecutionException.class, () -> await(update)).getCause();
        assertEquals(state, assertInstanceOf(PgException.class, error).getSqlState());
    }
}
