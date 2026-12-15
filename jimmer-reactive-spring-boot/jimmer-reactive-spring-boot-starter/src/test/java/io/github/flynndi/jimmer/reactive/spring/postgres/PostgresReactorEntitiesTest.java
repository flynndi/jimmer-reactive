package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Set;

import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.ast.query.Example;
import org.babyfish.jimmer.sql.exception.EmptyResultException;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.hr.*;
import org.babyfish.jimmer.sql.model.hr.dto.DepartmentCompositeView;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;

class PostgresReactorEntitiesTest extends PostgresTestSupport {

    private ReactorJSqlClient client;

    @BeforeEach
    void createDepartments() {
        await(db.sql("""
                create table department(id bigint primary key, name text, deleted_millis bigint);
                create table employee(id bigint primary key, name text, deleted_millis bigint, department_id bigint);
                insert into department values (1, 'sales', 0), (2, 'hidden', 0), (3, 'archived', 1);
                insert into employee values (10, 'Amy', 0, 1), (11, 'hidden', 0, 1), (12, 'former', 123, 1)
                """).then());
        client = ReactorJSqlClient.create(factory, clientBuilder(Department.class, Employee.class)
                .addFilters(new Filter<DepartmentProps>() {
                    @Override
                    public void filter(FilterArgs<DepartmentProps> args) {
                        args.where(args.getTable().name().ne("hidden"));
                    }
                }, new Filter<EmployeeProps>() {
                    @Override
                    public void filter(FilterArgs<EmployeeProps> args) {
                        args.where(args.getTable().name().ne("hidden"));
                    }
                }).build());
    }

    @Test
    void idLookupsAndViewsKeepRootAndAssociationFiltersAcrossSubscriptions() {
        var entities = client.getEntities();
        var ids = List.of(1L, 1L, 2L, 3L, 99L);
        var fetch = DepartmentFetcher.$.name().employees(EmployeeFetcher.$.name());
        var views = entities.findMapByIds(DepartmentCompositeView.class, ids);
        var lookup = client.findByIds(fetch, ids);
        var showBob = db.sql("insert into employee values (13, 'Bob', 0, 1)").then();
        assertEquals(Set.of(1L), await(client.findMapByIds(Department.class, ids)).keySet());
        assertNull(await(entities.findById(fetch, 2L)));
        assertThrows(EmptyResultException.class, () -> await(entities.findOneById(Department.class, 3L)));
        var map = await(views);
        assertEquals(Set.of(1L), map.keySet());
        assertEquals("1", map.get(1L).getId());
        assertEquals(List.of("Amy"), map.get(1L).getEmployees().stream().map(e -> e.getName()).toList());
        assertEquals(1, await(lookup).getFirst().employees().size());
        var example = Example.of(DepartmentDraft.$.produce(d -> d.setName("sales")));
        assertEquals("1", await(entities.findExample(DepartmentCompositeView.class, example)).getFirst().getId());
        var row = await(tx.transactional(showBob.then(lookup))).getFirst();
        assertEquals(List.of("Amy", "Bob"), row.employees().stream().map(Employee::name).sorted().toList());
        assertEquals(2, await(views).get(1L).getEmployees().size());
    }

    @Test
    void deleteCommandsRespectDissociationAndDeduplicateAuthorizedIds() {
        var command = client.getEntities().deleteAllCommand(Department.class, List.of(1L, 1L, 99L))
                .setMode(DeleteMode.LOGICAL).setDissociateAction(EmployeeProps.DEPARTMENT, DissociateAction.DELETE);
        var remove = command.setTransactionRequired(true).execute();
        assertThrows(IllegalStateException.class, () -> await(remove));
        assertNotNull(await(client.findById(Department.class, 1L)));
        var result = await(tx.transactional(remove));
        assertEquals(1, result.getAffectedRowCount(Department.class));
        assertEquals(2, result.getAffectedRowCount(Employee.class));
        assertEquals(123L, await(db.sql("select deleted_millis from employee where id = 12").mapValue(Long.class).one()));
        assertEquals(0, await(tx.transactional(remove)).getTotalAffectedRowCount());
        assertEquals(1, await(client.deleteById(Department.class, 2L, DeleteMode.PHYSICAL))
                .getAffectedRowCount(Department.class));
        assertEquals(0L, await(db.sql("select count(*) from department where id = 2").mapValue(Long.class).one()));
    }
}
