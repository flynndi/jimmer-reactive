package io.github.flynndi.jimmer.reactive.r2dbc.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.REPLACE;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.model.hr.Department;
import org.babyfish.jimmer.sql.model.hr.Employee;
import org.babyfish.jimmer.sql.model.wild.Task;
import org.babyfish.jimmer.sql.model.wild.Worker;
import org.babyfish.jimmer.sql.model.wild.WorkerDraft;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.r2dbc.spi.R2dbcDataIntegrityViolationException;

class PostgresMutationTest extends PostgresTestSupport {

    private final List<String> sql = new ArrayList<>();
    private ReactiveJSqlClient client;

    @BeforeEach
    void createClient() {
        client = clientBuilder(Worker.class, Task.class, Book.class, BookStore.class, Author.class, Country.class,
                Department.class, Employee.class)
                .setExecutor(new R2dbcReactiveExecutor(new ReactiveExecutor() {
                    @Override
                    public CompletionStage<ReactiveResultSet> select(ReactiveConnection c, String statement,
                            List<Object> args) {
                        sql.add(statement);
                        return DEFAULT.select(c, statement, args);
                    }

                    @Override
                    public CompletionStage<Integer> update(ReactiveConnection c, String statement, List<Object> args) {
                        sql.add(statement);
                        return DEFAULT.update(c, statement, args);
                    }
                }))
                .build();
    }

    private void createWorkerTables() throws Exception {
        await(db.update("create temporary table worker(id bigint generated always as identity primary key, name text)",
                List.of()));
        await(db.update("""
                create temporary table task(
                    id bigint generated always as identity primary key, name text unique,
                    owner_id bigint not null references pg_temp.worker
                )
                """, List.of()));
    }

    @Test
    void bindsTheGeneratedParentIdBeforeInsertingChildren() throws Exception {
        createWorkerTables();
        var input = WorkerDraft.$.produce(d -> d.setName("Ada")
                .addIntoTasks(t -> t.setTaskName("first")).addIntoTasks(t -> t.setTaskName("second")));
        var result = await(client.save(input, INSERT_ONLY, APPEND));
        assertEquals(1, result.getAffectedRowCount(Worker.class));
        assertEquals(2, result.getAffectedRowCount(Task.class));
        assertOrder("insert into WORKER(", "insert into TASK(", "insert into TASK(");
        var worker = result.getModifiedEntity();
        var rows = await(db.select("select id, name, owner_id from pg_temp.task order by id", List.of())).rows();
        assertEquals(2, rows.size());
        for (int i = 0; i < rows.size(); i++) {
            var task = worker.tasks().get(i);
            assertEquals(task.id(), rows.get(i).get(0));
            assertEquals(task.taskName(), rows.get(i).get(1));
            assertEquals(worker.id(), rows.get(i).get(2));
            assertEquals(worker.id(), task.owner().id());
        }
    }

    @Test
    void failedChildStopsTheRemainingInserts() throws Exception {
        createWorkerTables();
        var input = WorkerDraft.$.produce(d -> d.setName("Ada").addIntoTasks(t -> t.setTaskName("same"))
                .addIntoTasks(t -> t.setTaskName("same")).addIntoTasks(t -> t.setTaskName("skipped")));
        var command = client.saveCommand(input).setMode(INSERT_ONLY).setAssociatedModeAll(APPEND)
                .setConstraintViolationTranslatable(false);
        var failure = assertThrows(ExecutionException.class, () -> await(command.execute()));
        assertInstanceOf(R2dbcDataIntegrityViolationException.class, failure.getCause());
        assertOrder("insert into WORKER(", "insert into TASK(", "insert into TASK(");
        var rows = await(db.select("select name from pg_temp.task", List.of())).rows();
        assertEquals(List.of("same"), rows.stream().map(row -> row.get(0)).toList());
    }

    @Test
    void staleVersionCannotOverwriteTheSuccessfulUpdate() throws Exception {
        var id = UUID.randomUUID();
        await(db.update("create temporary table book_store(id uuid primary key, name text, version int)", List.of()));
        await(db.update("insert into pg_temp.book_store values ($1, 'initial', 0)", List.of(id)));
        var patch = BookStoreDraft.$.produce(d -> d.setId(id).setName("updated").setVersion(0));
        assertEquals(1, await(client.save(patch, UPDATE_ONLY, REPLACE)).getModifiedEntity().version());
        var stale = BookStoreDraft.$.produce(patch, d -> d.setName("stale"));
        var failure = assertThrows(ExecutionException.class, () -> await(client.save(stale, UPDATE_ONLY, REPLACE)));
        assertInstanceOf(SaveException.OptimisticLockError.class, failure.getCause());
        assertOrder("select ", "update BOOK_STORE ", "select ", "update BOOK_STORE ");
        var store = await(client.findById(BookStoreFetcher.$.name().version(), id));
        assertEquals("updated", store.name());
        assertEquals(1, store.version());
    }

    @Test
    void logicallyDeletesLiveChildrenBeforeTheirParentOnlyOnce() throws Exception {
        await(db.update("create temporary table department(id bigint primary key, deleted_millis bigint)", List.of()));
        await(db.update("create temporary table employee(id bigint primary key, department_id bigint, deleted_millis bigint)",
                List.of()));
        await(db.update("insert into pg_temp.department values (1, 0)", List.of()));
        await(db.update("insert into pg_temp.employee values (10, 1, 0), (11, 1, 123)", List.of()));
        var result = await(client.deleteById(Department.class, 1L));
        assertEquals(1, result.getAffectedRowCount(Employee.class));
        assertEquals(1, result.getAffectedRowCount(Department.class));
        assertOrder("select ", "select ", "update EMPLOYEE ", "update DEPARTMENT ");
        var rows = await(db.select("select deleted_millis from pg_temp.employee order by id", List.of())).rows();
        assertTrue((long) rows.getFirst().get(0) > 0);
        assertEquals(123L, rows.get(1).get(0));
        assertEquals(0, await(client.deleteById(Department.class, 1L)).getTotalAffectedRowCount());
    }

    private void assertOrder(String... prefixes) {
        assertEquals(prefixes.length, sql.size(), sql::toString);
        for (int i = 0; i < prefixes.length; i++) {
            assertTrue(sql.get(i).startsWith(prefixes[i]), sql::toString);
        }
    }
}
