package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;

import org.babyfish.jimmer.sql.JoinType;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.hr.Department;
import org.babyfish.jimmer.sql.model.hr.DepartmentProps;
import org.babyfish.jimmer.sql.model.hr.DepartmentTable;
import org.babyfish.jimmer.sql.model.hr.Employee;
import org.babyfish.jimmer.sql.model.hr.EmployeeTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.LogicalDeletedBehavior;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.*;
import io.vertx.pgclient.PgException;

class PostgresFilterTest extends PostgresTestSupport {

    @Test
    void derivedClientsKeepIndependentFiltersAndLogicalDeletion() throws Exception {
        await(pool.query("create temporary table department(id bigint primary key, name text, deleted_millis bigint)")
                .execute());
        await(pool.query("insert into pg_temp.department values (1, 'hr', 0), (2, 'sales', 0), (3, 'it', 0), (4, 'sales', 1)")
                .execute());
        var sql = new ArrayList<String>();
        var bindings = new ArrayList<List<Object>>();
        var sales = new SalesOnly();
        var root = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Department.class, Employee.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .addFilters(new SkipFirst())
                .addDisabledFilters(Arrays.asList(sales, null, sales))
                .setExecutor((connection, statement, args) -> {
                    sql.add(statement);
                    bindings.add(args);
                    return ReactiveExecutor.DEFAULT.select(connection, statement, args);
                }).build();

        assertSame(root, root.filters(cfg -> cfg.disable(sales)));
        var limited = root.filters(cfg -> cfg.enableByTypes(SalesOnly.class));
        var allLive = limited.filters(cfg -> cfg.disableByTypes(SkipFirst.class, SalesOnly.class));
        var deleted = allLive.filters(cfg -> cfg.setBehavior(Department.class, LogicalDeletedBehavior.REVERSED));
        assertSame(root.getTriggers(), limited.getTriggers());
        assertNotSame(root.getFilters(), limited.getFilters());
        assertEquals(List.of(2L, 3L), departmentIds(root));
        assertEquals(List.of(2L), departmentIds(limited));
        assertEquals(List.of(1L, 2L, 3L), departmentIds(allLive));
        assertEquals(List.of(4L), departmentIds(deleted));
        assertEquals(List.of(2L, 3L), departmentIds(root));

        var select = "select tb_1_.ID from DEPARTMENT tb_1_ where tb_1_.DELETED_MILLIS ";
        var order = " order by tb_1_.ID asc";
        assertEquals(List.of(
                select + "= $1 and tb_1_.ID > $2" + order,
                select + "= $1 and tb_1_.ID > $2 and tb_1_.NAME = $3" + order,
                select + "= $1" + order,
                select + "<> $1" + order,
                select + "= $1 and tb_1_.ID > $2" + order), sql);
        assertEquals(List.of(
                List.of(0L, 1L), List.of(0L, 1L, "sales"), List.of(0L), List.of(0L), List.of(0L, 1L)), bindings);
    }

    private static List<Long> departmentIds(ReactiveJSqlClient client) throws Exception {
        var table = DepartmentTable.$;
        return await(client.createQuery(table).orderBy(table.id()).select(table.id()).execute());
    }

    @Test
    void filterChangesShareTheBoundConnectionAndExpireWithItsCallback() throws Exception {
        var root = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Department.class, Employee.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .addDisabledFilters(new SalesOnly())
                .build();
        var sales = root.filters(cfg -> cfg.enableByTypes(SalesOnly.class));
        var leaked = new AtomicReference<ReactiveJSqlClient>();
        var raw = await(pool.getConnection());
        var table = DepartmentTable.$;
        try {
            await(raw.query("create temporary table department(id bigint primary key, name text, deleted_millis bigint)")
                    .execute());
            await(raw.query("insert into pg_temp.department values (1, 'hr', 0), (2, 'sales', 0), (3, 'sales', 1)").execute());
            var ids = await(sales.withConnection(new VertxReactiveConnection(raw), bound -> {
                var derived = bound.filters(cfg -> cfg.setBehavior(LogicalDeletedBehavior.IGNORED));
                leaked.set(derived);
                return derived.createQuery(table).orderBy(table.id()).select(table.id()).execute();
            }));
            assertEquals(List.of(2L, 3L), ids);
        } finally {
            await(raw.close());
        }
        var failure = assertThrows(ExecutionException.class, () -> departmentIds(leaked.get()));
        assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertEquals(List.of(2L), departmentIds(sales));
    }

    private static final class SalesOnly implements Filter<DepartmentProps> {
        @Override
        public void filter(FilterArgs<DepartmentProps> args) {
            args.where(args.getTable().name().eq("sales"));
        }
    }

    private static final class SkipFirst implements Filter<DepartmentProps> {
        @Override
        public void filter(FilterArgs<DepartmentProps> args) {
            args.where(args.getTable().id().gt(1L));
        }
    }

    @Test
    void appliesOneFilterPerExecutionAndReusesPoolAfterSqlFailure() throws Exception {
        await(pool.query("create temporary table book(id bigint primary key)").execute());
        await(pool.query("insert into pg_temp.book values (1), (2), (3)").execute());
        var sql = new ArrayList<String>();
        var bindings = new ArrayList<List<Object>>();
        Filter<BookProps> visible = new Filter<>() {
            @Override
            public void filter(FilterArgs<BookProps> args) {
                args.where(args.getTable().id().gt(1L));
            }
        };
        List<Filter<BookProps>> filters = Arrays.asList(visible, null, visible);
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Book.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .addFilters(filters)
                .setExecutor((connection, statement, args) -> {
                    sql.add(statement);
                    bindings.add(args);
                    return ReactiveExecutor.DEFAULT.select(connection, statement, args);
                }).build();
        var book = BookTable.$;
        var bad = client.createQuery(book).select(book.name());
        var failure = assertThrows(ExecutionException.class, () -> await(bad.execute()));
        assertEquals("42703", assertInstanceOf(PgException.class, failure.getCause()).getSqlState());

        var ids = client.createQuery(book).orderBy(book.id()).select(book.id());
        assertEquals(List.of(2L, 3L), await(ids.execute()));
        assertEquals(List.of(2L, 3L), await(ids.execute()));
        assertEquals(sql.get(1), sql.get(2));
        assertTrue(sql.get(1).contains("where tb_1_.ID > $1"), sql.get(1));
        assertTrue(await(client.createQuery(book).orderBy(book.id().desc()).exists()));
        assertEquals("select 1 from BOOK tb_1_ where tb_1_.ID > $1 limit $2", sql.get(3));
        assertEquals(List.of(List.of(1L), List.of(1L), List.of(1L), List.of(1L, 1)), bindings);
    }

    @Test
    void countPreservesTheFilterOnAJoinUsedOnlyByTheProjection() throws Exception {
        await(pool.query("create temporary table department(id bigint primary key, name text, deleted_millis bigint)")
                .execute());
        await(pool.query("create temporary table employee(id bigint primary key, department_id bigint, deleted_millis bigint)")
                .execute());
        await(pool.query("insert into pg_temp.department values (1, 'visible', 0), (2, 'hidden', 0)").execute());
        await(pool.query("insert into pg_temp.employee values (1, 2, 0), (2, 1, 0), (3, 1, 0)").execute());

        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Department.class, Employee.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .addFilters(new Filter<DepartmentProps>() {
                    @Override
                    public void filter(FilterArgs<DepartmentProps> args) {
                        args.where(args.getTable().name().eq("visible"));
                    }
                }).build();
        var employee = EmployeeTable.$;
        var names = client.createQuery(employee).orderBy(employee.id())
                .select(employee.department(JoinType.INNER).name());

        assertEquals(2L, await(names.fetchUnlimitedCount()));
        var page = await(names.fetchPage(0, 1));
        assertEquals(2L, page.getTotalRowCount());
        assertEquals(List.of("visible"), page.getRows());
        assertEquals(List.of("visible", "visible"), await(names.execute()));
    }
}
