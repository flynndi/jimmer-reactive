package io.github.flynndi.jimmer.reactive.testing;

import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.babyfish.jimmer.sql.model.mysql.*;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;

/** R2DBC and Vert.x run the same operations in a caller-owned MySQL or MariaDB transaction. */
public interface MySqlBookTests {

    String CREATE = "create temporary table MYSQL_BOOK(ID bigint auto_increment primary key, " +
            "NAME varchar(64) not null unique, EDITION int not null, COVER varbinary(32)) engine=InnoDB auto_increment=41";

    ReactiveConnection session();

    ReactiveJSqlClient books(ReactiveExecutor executor);

    void rollback() throws Exception;

    int errorCode(Throwable cause);

    @Test
    default void bindsFiltersAndPagesTheOrderedResult() throws Exception {
        var sql = books(ReactiveExecutor.DEFAULT);
        var table = BookTable.$;
        var bytes = new byte[] { 0, 42, -1 };
        get(session().update("insert into MYSQL_BOOK(NAME, EDITION, COVER) values " +
                "('A', 2, null), ('B', 3, ?), ('C', 1, null), ('D', 4, null)", List.of(bytes)));
        var query = sql.createQuery(table).where(table.edition().ge(2), table.name().ne("D"))
                .orderBy(table.edition().desc()).select(table);
        var first = get(query.fetchPage(0, 1));
        assertEquals(2L, first.getTotalRowCount());
        assertEquals("B", first.getRows().getFirst().name());
        assertArrayEquals(bytes, first.getRows().getFirst().cover());
        var last = get(query.fetchPage(1, 1)).getRows().getFirst();
        assertEquals("A", last.name());
        assertNull(last.cover());
    }

    @Test
    default void insertsAssignedAndGeneratedKeysAndReadsBackOnTheSameSession() throws Exception {
        var sql = books(ReactiveExecutor.DEFAULT);
        var bytes = new byte[] { 1, 0, -1 };
        var first = BookDraft.$.produce(d -> d.setId(7).setName("A").setEdition(1).setCover(null));
        var next = BookDraft.$.produce(d -> d.setName("Jimmer's ? 中文").setEdition(2).setCover(bytes));
        var assigned = get(sql.saveCommand(first).setMode(INSERT_ONLY).execute());
        assertEquals(7L, assigned.getModifiedEntity().id());
        var generated = get(sql.saveCommand(next).setMode(INSERT_ONLY).execute()).getModifiedEntity();
        assertEquals(41L, generated.id());
        assertNull(get(sql.findById(Book.class, 7L)).cover());
        assertArrayEquals(bytes, get(sql.findById(Book.class, generated.id())).cover());
        var table = BookTable.$;
        assertEquals(41L, get(sql.createQuery(table).where(table.name().eq(next.name())).select(table.id()).fetchOne()));
    }

    @Test
    default void batchInsertMatchesEachGeneratedKeyToItsInput() throws Exception {
        get(session().update("set session auto_increment_increment = 3", List.of()));
        var sql = books(ReactiveExecutor.DEFAULT);
        var inputs = List.of(book("B", 1), book("A", 1), book("C", 1));
        var batch = get(sql.saveEntitiesCommand(inputs).setMode(INSERT_ONLY).execute());
        var stored = get(session().select("select ID, NAME from MYSQL_BOOK order by ID", List.of())).rows();
        assertEquals(inputs.size(), stored.size());
        assertEquals(inputs.size(), batch.getAffectedRowCount(Book.class));
        for (int i = 0; i < inputs.size(); ++i) {
            assertEquals(inputs.get(i).name(), stored.get(i).get(1));
            assertEquals(stored.get(i).get(0), batch.getItems().get(i).getModifiedEntity().id());
        }
        assertEquals(3L, (Long) stored.get(1).get(0) - (Long) stored.getFirst().get(0));
    }

    @Test
    default void resolvesTheOriginalIdForBothChangedAndUnchangedUpserts() throws Exception {
        int unchanged = unchangedRows();
        var counts = new ArrayList<Integer>();
        var sql = books(new ReactiveExecutor() {
            @Override
            public CompletionStage<ReactiveResultSet> select(ReactiveConnection c, String sql, List<Object> args) {
                return DEFAULT.select(c, sql, args);
            }

            @Override
            public CompletionStage<Integer> update(ReactiveConnection c, String sql, List<Object> args) {
                return DEFAULT.update(c, sql, args).thenApply(count -> {
                    counts.add(count);
                    return count;
                });
            }
        });
        var first = book("A", 1);
        var update = book("A", 2);
        var inserted = get(sql.save(first));
        var changed = get(sql.save(update));
        var same = get(sql.save(update));
        assertEquals(List.of(1, 2, unchanged), counts);
        assertEquals(1, inserted.getAffectedRowCount(Book.class));
        assertEquals(1, changed.getAffectedRowCount(Book.class));
        assertEquals(unchanged, same.getAffectedRowCount(Book.class));
        for (var result : List.of(inserted, changed, same)) {
            assertTrue(result.isAccepted());
            assertEquals(41L, result.getModifiedEntity().id());
        }
        assertEquals(2, get(sql.findById(Book.class, 41L)).edition());
    }

    @Test
    default void correlatesRepeatedKeysWithStoredRowsAcrossGaps() throws Exception {
        get(session().update("set session auto_increment_increment = 3", List.of()));
        var sql = books(ReactiveExecutor.DEFAULT);
        var repeated = book("A", 2);
        var inputs = List.of(book("A", 1), book("B", 1), repeated, repeated);
        var saved = get(sql.saveEntitiesCommand(inputs).execute());
        var rows = get(session().select("select ID, EDITION from MYSQL_BOOK order by NAME", List.of())).rows();
        assertEquals(2, rows.size());
        long a = (Long) rows.getFirst().get(0);
        long b = (Long) rows.getLast().get(0);
        assertTrue(b > a + 1);
        assertEquals(List.of(a, b, a, a), saved.getItems().stream().map(i -> i.getModifiedEntity().id()).toList());
        assertEquals(List.of(1, 1, 2, 2), saved.getItems().stream().map(i -> i.getModifiedEntity().edition()).toList());
        assertEquals(2, rows.getFirst().get(1));
        assertEquals(1, rows.getLast().get(1));
        assertEquals(3 + unchangedRows(), saved.getAffectedRowCount(Book.class));
        for (int i = 0; i < inputs.size(); i++) {
            assertSame(inputs.get(i), saved.getItems().get(i).getOriginalEntity());
        }
    }

    @Test
    default void conflictingExplicitIdStopsTheBatchAndLeavesRollbackToTheCaller() throws Exception {
        var sql = books(ReactiveExecutor.DEFAULT);
        var conflict = BookDraft.$.produce(book("A", 2), d -> d.setId(99));
        var inputs = List.of(book("A", 1), conflict, book("B", 1));
        var failure = assertThrows(ExecutionException.class, () -> get(sql.saveEntitiesCommand(inputs).execute()));
        assertEquals(1062, errorCode(failure.getCause()));
        var table = BookTable.$;
        assertEquals(List.of(41L), get(sql.createQuery(table).select(table.id()).execute()));
        assertEquals(1, get(sql.findById(Book.class, 41L)).edition());
        rollback();
        assertTrue(get(session().select("select ID from MYSQL_BOOK", List.of())).rows().isEmpty());
    }

    default int unchangedRows() {
        return 1;
    }

    private static Book book(String name, int edition) {
        return BookDraft.$.produce(d -> d.setName(name).setEdition(edition));
    }

    private static <T> T get(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }
}
