package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.exception.EmptyResultException;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.hr.*;
import org.babyfish.jimmer.sql.model.hr.dto.DepartmentCompositeView;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.testing.TestCache;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;

class PostgresIdQueryTest extends PostgresTestSupport {

    private static final List<String> SETUP = List.of(
            "create temporary table department(id bigint primary key, name text, deleted_millis bigint)",
            "create temporary table employee(id bigint primary key, name text, deleted_millis bigint, department_id bigint)",
            "insert into pg_temp.department values (1, 'sales', 0), (2, 'hidden', 0), (3, 'old', 1), (4, 'ops', 0)",
            "insert into pg_temp.employee values (10, 'Amy', 0, 1), (11, 'hidden', 0, 1), (12, 'old', 1, 1)");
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

    private final List<String> statements = new ArrayList<>();
    private final List<List<Object>> bindings = new ArrayList<>();

    private ReactiveJSqlClient client() throws Exception {
        for (String sql : SETUP) {
            await(pool.query(sql).execute());
        }
        return ReactiveJSqlClient.newBuilder().setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(Department.class, Employee.class))
                .addFilters(DEPARTMENTS, EMPLOYEES)
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setExecutor((connection, sql, args) -> {
                    statements.add(sql);
                    bindings.add(args);
                    return ReactiveExecutor.DEFAULT.select(connection, sql, args);
                }).build();
    }

    @Test
    void cachedRowsRespectImplicitCollectionVisibilityAndBypassCrossTableSqlFormulas() throws Exception {
        for (String sql : SETUP)
            await(pool.query(sql).execute());
        var cache = new TestCache();
        var client = ReactiveJSqlClient.newBuilder().setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(Department.class, Employee.class))
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setCacheFactory(new ReactiveCacheFactory() {
                    @Override
                    public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
                        return type.getJavaClass() == Department.class ? cache : null;
                    }
                }).build();
        await(client.findById(Department.class, 1L));
        var row = await(client.findById(DepartmentFetcher.$.employeeIds(), 1L));
        assertEquals(Set.of(10L, 11L), Set.copyOf(row.employeeIds()));
        assertTrue(((ImmutableSpi) row).__isVisible("employeeIds"));
        assertFalse(((ImmutableSpi) row).__isVisible("employees"));
        assertEquals(1, cache.writes);

        var counts = DepartmentFetcher.$.employeeCount();
        assertEquals(3L, await(client.findById(counts, 1L)).employeeCount());
        await(pool.query("update pg_temp.employee set department_id = 4 where id = 10").execute());
        assertEquals(2L, await(client.findById(counts, 1L)).employeeCount());
        assertEquals(2, cache.reads);
    }

    @Test
    void requiredLookupsRejectMissingAndFilteredRows() throws Exception {
        var client = client();
        assertEquals("sales", await(client.findOneById(Department.class, 1L)).name());
        var fetched = await(client.findOneById(FETCH, 1L));
        assertEquals(List.of("Amy"), fetched.employees().stream().map(Employee::name).toList());
        assertFilteredView(List.of(await(client.findOneById(DepartmentCompositeView.class, 1L))));
        for (long id : List.of(2L, 3L, 99L)) {
            assertNull(await(client.findById(FETCH, id)));
            var plain = assertThrows(ExecutionException.class, () -> await(client.findOneById(Department.class, id)));
            var projected = assertThrows(ExecutionException.class, () -> await(client.findOneById(FETCH, id)));
            assertInstanceOf(EmptyResultException.class, plain.getCause());
            assertInstanceOf(EmptyResultException.class, projected.getCause());
        }
    }

    @Test
    void mapUsesEntityIdsEvenWhenTheViewDisplaysStrings() throws Exception {
        var client = client();
        var entities = await(client.findMapByIds(Department.class, IDS));
        assertEquals(Set.of(1L, 4L), entities.keySet());
        assertEquals("ops", entities.get(4L).name());
        var fetched = await(client.getEntities().findMapByIds(FETCH, IDS));
        assertEquals("[1:sales[Amy], 4:ops[]]", snapshot(List.copyOf(fetched.values())));
        var views = await(client.findMapByIds(DepartmentCompositeView.class, singlePassIds()));
        assertEquals(Set.of(1L), views.keySet());
        assertFilteredView(List.of(views.get(1L)));
        assertEquals(5, statements.size());
    }

    @Test
    void appliesRootAndAssociationFiltersToIdLookups() throws Exception {
        var client = client();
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
}
