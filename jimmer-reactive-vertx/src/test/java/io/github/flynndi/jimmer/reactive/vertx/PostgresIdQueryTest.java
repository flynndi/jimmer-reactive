package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import org.babyfish.jimmer.sql.JSqlClient;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.hr.*;
import org.babyfish.jimmer.sql.model.hr.dto.DepartmentCompositeView;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class PostgresIdQueryTest extends PostgresTestSupport {

    private static final List<String> SETUP = List.of(
            "create temporary table department(id bigint primary key, name text, deleted_millis bigint)",
            "create temporary table employee(id bigint primary key, name text, deleted_millis bigint, department_id bigint)",
            "insert into pg_temp.department values (1, 'sales', 0), (2, 'hidden', 0), (3, 'old', 1), (4, 'ops', 0)",
            "insert into pg_temp.employee values (10, 'Amy', 0, 1), (11, 'hidden', 0, 1), (12, 'old', 1, 1)"
    );
    private static final List<Long> IDS = Arrays.asList(1L, null, 2L, 1L, 3L, 4L, 99L);
    private static final DepartmentFetcher FETCH = DepartmentFetcher.$.name().employees(EmployeeFetcher.$.name());
    private static final Filter<DepartmentProps> DEPARTMENTS = new Filter<>() {
        @Override
        public void filter(FilterArgs<DepartmentProps> args) {
            args.where(args.getTable().name().ne("hidden"));
        }
    };
    private static final Filter<EmployeeProps> EMPLOYEES = new Filter<>() {
        @Override
        public void filter(FilterArgs<EmployeeProps> args) {
            args.where(args.getTable().name().ne("hidden"));
        }
    };

    @Test
    void matchesJdbcForRootAndAssociationFilters(@TempDir Path dir) throws Exception {
        var reference = JdbcReference.run(getClass(), dir);
        for (String sql : SETUP) {
            await(pool.query(sql).execute());
        }
        var statements = new ArrayList<String>();
        var bindings = new ArrayList<List<Object>>();
        var client = ReactiveJSqlClient.newBuilder().setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(Department.class, Employee.class))
                .addFilters(DEPARTMENTS, EMPLOYEES)
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setExecutor((connection, sql, args) -> {
                    statements.add(sql);
                    bindings.add(args);
                    return ReactiveExecutor.DEFAULT.select(connection, sql, args);
                }).build();

        var single = await(client.findById(FETCH, 1L));
        assertEquals(List.of("Amy"), single.employees().stream().map(Employee::name).toList());
        assertEquals(2, statements.size());
        assertTrue(statements.getFirst().contains(".ID = $1"), statements::toString);
        assertNull(await(client.findById(Department.class, 2L)));
        assertNull(await(client.findById(FETCH, 3L)));
        assertNull(await(client.findById(Department.class, 99L)));
        assertEquals(5, statements.size());

        var many = await(client.findByIds(FETCH, IDS));
        assertEquals(7, statements.size());
        assertTrue(statements.get(5).contains(".ID in ($1, $2, $3, $4, $5)"), statements::toString);
        assertEquals(List.of(1L, 2L, 3L, 4L, 99L), bindings.get(5).subList(0, 5));
        assertEquals("[1:sales[Amy], 4:ops[]]", snapshot(many));
        assertEquals(Files.readString(reference), snapshot(many));
        var plain = await(client.findByIds(Department.class, List.of(4L, 4L)));
        assertEquals(List.of("ops"), plain.stream().map(Department::name).toList());
        assertTrue(statements.getLast().contains(".ID = $1"), statements::toString);
        assertFilteredView(await(client.findByIds(DepartmentCompositeView.class, Set.of(1L, 2L))));
        assertFilteredView(await(client.findByIds(DepartmentCompositeView.class, singlePassIds())));
    }

    private static Iterable<Long> singlePassIds() {
        var iterator = List.of(1L, 2L).iterator();
        return () -> iterator;
    }

    private static void assertFilteredView(List<DepartmentCompositeView> views) {
        assertEquals(1, views.size());
        var view = views.getFirst();
        assertEquals("1", view.getId());
        assertEquals(List.of("Amy"), view.getEmployees().stream().map(e -> e.getName()).toList());
    }

    private static String snapshot(List<Department> rows) {
        return rows.stream().map(d -> d.id() + ":" + d.name() +
                d.employees().stream().map(Employee::name).toList()).sorted().toList().toString();
    }

    public static void main(String[] args) throws Exception {
        var client = JSqlClient.newBuilder().setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(Department.class, Employee.class))
                .addFilters(DEPARTMENTS, EMPLOYEES).build();
        try (var con = JdbcReference.connect(); var stmt = con.createStatement()) {
            for (String sql : SETUP) {
                stmt.execute(sql);
            }
            var entities = client.getEntities().forConnection(con);
            Files.writeString(Path.of(args[0]), snapshot(entities.findByIds(FETCH, IDS)));
            assertFilteredView(entities.findByIds(DepartmentCompositeView.class, Set.of(1L, 2L)));
            assertFilteredView(entities.findByIds(DepartmentCompositeView.class, singlePassIds()));
        }
    }
}
