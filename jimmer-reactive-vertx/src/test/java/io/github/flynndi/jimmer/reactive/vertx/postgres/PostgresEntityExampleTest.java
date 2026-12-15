package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.ast.LikeMode;
import org.babyfish.jimmer.sql.ast.query.Example;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.hr.*;
import org.babyfish.jimmer.sql.model.hr.dto.EmployeeView;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;

class PostgresEntityExampleTest extends PostgresTestSupport {

    private final List<String> statements = new ArrayList<>();
    private final List<List<Object>> bindings = new ArrayList<>();

    private ReactiveJSqlClient.Builder builder(Class<?>... types) {
        return ReactiveJSqlClient.newBuilder()
                .setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(types))
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setExecutor((connection, sql, args) -> {
                    statements.add(sql);
                    bindings.add(args);
                    return ReactiveExecutor.DEFAULT.select(connection, sql, args);
                });
    }

    @Test
    void findAllSortsByUnselectedNullableColumnsAfterFiltering() throws Exception {
        await(pool.query("create temporary table stock_item(id bigint primary key, sku text, description text)").execute());
        await(pool.query("""
                insert into pg_temp.stock_item values (1, 'hidden', 'z'), (2, 'two', null),
                (3, 'three', 'a'), (4, 'four', 'b'), (5, 'five', 'b')
                """).execute());
        var entities = builder(StockItem.class).addFilters(new Filter<StockItemProps>() {
            @Override
            public void filter(FilterArgs<StockItemProps> args) {
                args.where(args.getTable().id().gt(1L));
            }
        }).build().getEntities();
        assertEquals(4, await(entities.findAll(StockItem.class)).size());
        var order = StockItemProps.DESCRIPTION.desc().nullsLast();
        var full = await(entities.findAll(StockItem.class, order, StockItemProps.ID.asc()));
        assertEquals(List.of(4L, 5L, 3L, 2L), full.stream().map(StockItem::id).toList());
        assertNull(full.getLast().description());
        var partial = await(entities.findAll(StockItemFetcher.$.sku(), order, StockItemProps.ID.asc()));
        assertEquals(List.of("four", "five", "three", "two"), partial.stream().map(StockItem::sku).toList());
        assertFalse(ImmutableObjects.isLoaded(partial.getFirst(), StockItemProps.DESCRIPTION));
        assertTrue(statements.getLast().endsWith("order by tb_1_.DESCRIPTION desc nulls last, tb_1_.ID asc"),
                statements::toString);
        assertEquals(List.of(List.of(1L), List.of(1L), List.of(1L)), bindings);
    }

    @Test
    void examplePreservesConditionsAndFiltersAcrossEntityFetcherAndView() throws Exception {
        await(pool.query("""
                create temporary table employee(id bigint primary key, name text, gender text,
                        deleted_millis bigint, department_id bigint)
                """).execute());
        await(pool.query("""
                insert into pg_temp.employee values (1, 'alex', 'M', 0, null), (2, 'alice', 'F', 0, null),
                (3, 'bob', 'M', 0, null), (4, 'albert', 'M', 0, null), (5, 'alan', 'M', 1, null)
                """).execute());
        var entities = builder(Employee.class, Department.class).addFilters(new Filter<EmployeeProps>() {
            @Override
            public void filter(FilterArgs<EmployeeProps> args) {
                args.where(args.getTable().id().gt(1L));
            }
        }).build().getEntities();
        var example = Example.of(EmployeeDraft.$.produce(d -> d.setName(" al ")))
                .trim().like(EmployeeProps.NAME, LikeMode.START);
        var order = EmployeeProps.ID.desc();
        var full = await(entities.findByExample(example, order));
        assertEquals(List.of(4L, 2L), full.stream().map(Employee::id).toList());
        assertTrue(ImmutableObjects.isLoaded(full.getFirst(), EmployeeProps.GENDER));
        var projected = await(entities.findByExample(example, EmployeeFetcher.$.name(), order));
        assertEquals(List.of("albert", "alice"), projected.stream().map(Employee::name).toList());
        assertFalse(ImmutableObjects.isLoaded(projected.getFirst(), EmployeeProps.GENDER));
        var views = await(entities.findExample(EmployeeView.class, example, order));
        assertEquals(List.of("4", "2"), views.stream().map(EmployeeView::getId).toList());
        assertEquals(List.of("albert", "alice"), views.stream().map(EmployeeView::getName).toList());
        assertEquals(statements.get(1), statements.get(2));
        var expected = List.of("al%", 0L, 1L);
        assertEquals(List.of(expected, expected, expected), bindings);
        var all = await(entities.findAll(EmployeeView.class, order));
        assertEquals(List.of("4", "3", "2"), all.stream().map(EmployeeView::getId).toList());
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    void invalidSortAndMismatchedExampleTypesFailBeforeBorrowing() {
        var borrows = new AtomicInteger();
        var entities = builder(Employee.class, Department.class)
                .setConnectionManager(ReactiveConnectionManager.<ReactiveConnection> of(() -> {
                    borrows.incrementAndGet();
                    return CompletableFuture.failedFuture(new AssertionError("Unexpected connection acquisition"));
                }, ignored -> CompletableFuture.completedFuture(null))).build().getEntities();
        // Bypass compile-time type checking to exercise validation of dynamically supplied models.
        Example<Employee> wrong = (Example) Example.of(DepartmentDraft.$.produce(d -> d.setName("sales")));
        var failures = List.of(
                entities.findAll(Employee.class, DepartmentProps.NAME),
                entities.findByExample(wrong, EmployeeFetcher.$.name()),
                entities.findExample(EmployeeView.class, wrong));
        for (var stage : failures) {
            var cause = assertThrows(ExecutionException.class, () -> await(stage)).getCause();
            assertInstanceOf(IllegalArgumentException.class, cause);
            assertTrue(cause.getMessage().contains("Employee"), cause::getMessage);
            assertTrue(cause.getMessage().contains("Department"), cause::getMessage);
        }
        assertEquals(0, borrows.get());
    }
}
