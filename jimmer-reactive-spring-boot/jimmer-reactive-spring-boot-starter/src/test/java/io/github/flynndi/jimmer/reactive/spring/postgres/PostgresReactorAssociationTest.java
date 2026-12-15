package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.UUID;

import org.babyfish.jimmer.sql.association.meta.AssociationType;
import org.babyfish.jimmer.sql.ast.table.AssociationTable;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.model.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import reactor.core.publisher.Mono;

class PostgresReactorAssociationTest extends PostgresTestSupport {

    private final UUID book = UUID.randomUUID();
    private final UUID first = UUID.randomUUID();
    private final UUID second = UUID.randomUUID();
    private ReactorJSqlClient client;

    @BeforeEach
    void createMapping() {
        await(db.sql("""
                create table book(id uuid primary key);
                create table author(id uuid primary key, first_name text);
                create table book_author_mapping(
                    book_id uuid references book, author_id uuid references author, primary key(book_id, author_id)
                )
                """).then());
        await(db.sql("insert into book values ($1)").bind(0, book).then());
        await(db.sql("insert into author values ($1, 'A'), ($2, 'B')").bind(0, first).bind(1, second).then());
        client = ReactorJSqlClient.create(factory, clientBuilder(Book.class, BookStore.class, Author.class, Country.class)
                .setMutationTransactionRequired(true).build());
    }

    @Test
    void preparedAssociationQuerySeesReplacementAndReverseDeletesInTheOwningTransaction() {
        var links = client.getAssociations(BookProps.AUTHORS);
        var mapping = AssociationTable.of(BookTableEx.class, BookTableEx::authors);
        var names = client.createQuery(mapping).where(mapping.<UUID> sourceId().eq(book))
                .orderBy(mapping.target().firstName()).select(mapping.target().firstName()).execute();
        var add = links.ignoreConflict().saveCommand(book, first);
        var keep = add.deleteUnnecessary(false).execute();
        var replace = add.deleteUnnecessary(true).execute();
        assertThrows(IllegalStateException.class, () -> await(keep));
        assertEquals(List.of(), await(names));
        assertEquals(List.of("A"), await(tx.transactional(keep.then(names))));
        assertEquals(1, await(tx.transactional(links.insert(book, second))));
        assertEquals(0, await(tx.transactional(keep)));
        assertEquals(List.of("A", "B"), await(names));
        assertEquals(1, await(tx.transactional(replace)));
        assertEquals(List.of("A"), await(names));
        var remove = client.getAssociations(AssociationType.of(BookProps.AUTHORS)).reverse()
                .deleteCommand(first, book).execute();
        assertEquals(1, await(tx.transactional(remove)));
        assertEquals(0, await(tx.transactional(remove)));
        assertEquals(0L, countLinks());
    }

    @Test
    void deletingAnEndpointRollsBackItsLinksAndCanBeResubscribed() {
        var links = client.getAssociations(BookProps.AUTHORS.unwrap());
        var insert = links.insertAll(List.of(new Tuple2<>(book, first), new Tuple2<>(book, second)));
        assertEquals(2, await(tx.transactional(insert)));
        var remove = client.deleteByIds(Book.class, List.of(book, book));
        var rollback = new IllegalStateException("rollback");
        assertSame(rollback, assertThrows(IllegalStateException.class,
                () -> await(tx.transactional(remove.then(Mono.error(rollback))))));
        assertEquals(2L, countLinks());
        var result = await(tx.transactional(remove));
        assertEquals(1, result.getAffectedRowCount(Book.class));
        assertEquals(2, result.getAffectedRowCount(BookProps.AUTHORS));
        assertEquals(0L, countLinks());
    }

    private long countLinks() {
        return await(db.sql("select count(*) from book_author_mapping").mapValue(Long.class).one());
    }
}
