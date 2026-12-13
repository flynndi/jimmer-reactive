package io.github.flynndi.jimmer.reactive.vertx;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.model.hr.Department;
import org.babyfish.jimmer.sql.model.hr.DepartmentTable;
import org.babyfish.jimmer.sql.model.hr.Employee;
import org.babyfish.jimmer.sql.model.hr.EmployeeTable;
import org.babyfish.jimmer.sql.model.hr.dto.DepartmentCompositeView;
import org.babyfish.jimmer.sql.model.hr.dto.EmployeeView;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.TupleMapper;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;

class ReactiveViewTest {

    private final PendingTreeConnection connection = new PendingTreeConnection();
    private final ReactiveJSqlClient client = ReactiveJSqlClient.newBuilder()
            .setEntityManager(new EntityManager(Department.class, Employee.class))
            .setConnectionManager(ReactiveConnectionManager.of(
                    () -> completedFuture(connection), c -> completedFuture(null)))
            .build();

    @Test
    void scalarViewConvertsIdsWithoutAnotherStatement() {
        var table = EmployeeTable.$;
        var result = client.createQuery(table).select(table.fetch(EmployeeView.class)).execute().toCompletableFuture();
        connection.reply(row(2L, "Ada"), row(1L, "Bob"));
        assertEquals(List.of("2", "1"), result.resultNow().stream().map(EmployeeView::getId).toList());
        assertEquals("Ada", result.resultNow().getFirst().getName());
        assertEquals(1, connection.bindings.size());
    }

    @Test
    void tuplePreservesSiblingColumnAndRootOrderAfterLoadingChildren() {
        var table = DepartmentTable.$;
        var result = client.createQuery(table).select(table.name(), table.fetch(DepartmentCompositeView.class))
                .execute().toCompletableFuture();
        connection.reply(row("B", 2L), row("A", 1L));
        assertFalse(result.isDone());
        connection.reply(row(1L, 10L, "Ada"), row(2L, 20L, "Bob"));
        var rows = result.resultNow();
        assertEquals("B", rows.getFirst().get_1());
        assertEquals("2", rows.getFirst().get_2().getId());
        assertEquals("Bob", rows.getFirst().get_2().getEmployees().getFirst().getName());
        assertEquals("Ada", rows.getLast().get_2().getEmployees().getFirst().getName());
        assertEquals(2, connection.bindings.size());
    }

    @Test
    void customMapperReceivesTheConvertedViewOnce() {
        var table = DepartmentTable.$;
        var calls = new AtomicInteger();
        var result = client.createQuery(table).select(new TupleMapper<String>() {
            @Override
            public List<Selection<?>> getSelections() {
                return List.of(table.fetch(DepartmentCompositeView.class));
            }

            @Override
            public String createTuple(Object[] args) {
                calls.incrementAndGet();
                return ((DepartmentCompositeView) args[0]).getEmployees().getFirst().getName();
            }
        }).execute().toCompletableFuture();
        connection.reply(row(1L));
        assertEquals(0, calls.get());
        connection.reply(row(10L, "Ada"));
        assertEquals(List.of("Ada"), result.resultNow());
        assertEquals(1, calls.get());
    }
}
