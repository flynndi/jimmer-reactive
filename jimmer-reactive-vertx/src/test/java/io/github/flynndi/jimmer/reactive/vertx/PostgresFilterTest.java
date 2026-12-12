package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.model.*;
import io.vertx.pgclient.PgException;
import org.babyfish.jimmer.sql.JoinType;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.hr.Department;
import org.babyfish.jimmer.sql.model.hr.DepartmentProps;
import org.babyfish.jimmer.sql.model.hr.Employee;
import org.babyfish.jimmer.sql.model.hr.EmployeeTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;

class PostgresFilterTest extends PostgresTestSupport {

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
        await(pool.query("create temporary table department(id bigint primary key, name text, deleted_millis bigint)").execute());
        await(pool.query("create temporary table employee(id bigint primary key, department_id bigint, deleted_millis bigint)").execute());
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
