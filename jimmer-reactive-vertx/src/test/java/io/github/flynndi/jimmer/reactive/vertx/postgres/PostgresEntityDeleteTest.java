package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.model.embedded.*;
import org.babyfish.jimmer.sql.model.hr.Department;
import org.babyfish.jimmer.sql.model.hr.DepartmentTable;
import org.babyfish.jimmer.sql.model.hr.Employee;
import org.babyfish.jimmer.sql.model.hr.EmployeeTable;
import org.babyfish.jimmer.sql.model.ld.*;
import org.babyfish.jimmer.sql.runtime.LogicalDeletedBehavior;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.model.postgres.fetcher.*;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.ld.*;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBook;

class PostgresEntityDeleteTest extends PostgresSaveSupport {

    @Test
    void deletesDistinctLeafIdsWithoutAReadAndHonorsTransactionOverrides() throws Exception {
        await(observer.query("""
                insert into store(name) values ('owner');
                insert into store_book(name, store_id) values ('one', 101), ('two', 101), ('three', 101)
                """).execute());
        var command = client(true).getEntities().deleteCommand(StoreBook.class, 501L);
        var failure = assertThrows(ExecutionException.class, () -> await(command.execute()));
        assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertEquals(1, await(command.setTransactionRequired(false).execute()).getAffectedRowCount(StoreBook.class));

        var client = client(false);
        assertEquals(0, await(client.deleteById(StoreBook.class, 501L)).getTotalAffectedRowCount());
        var result = await(client.deleteByIds(StoreBook.class, List.of(502, 502L, 503L, 999L), DeleteMode.PHYSICAL));
        assertEquals(2, result.getTotalAffectedRowCount());
        assertEquals(2, result.getAffectedRowCount(StoreBook.class));
        assertTrue(await(client.getEntities().delete(StoreBook.class, 999L)).getAffectedRowCountMap().isEmpty());
        assertTrue(statements.isEmpty(), statements::toString);
        assertEquals(0, await(observer.query("select * from store_book").execute()).size());
    }

    @Test
    void logicalCascadeIgnoresDeletedParentsAndPhysicalModeRemovesHistory() throws Exception {
        await(observer.query("""
                create table department(id bigint primary key, deleted_millis bigint);
                create table employee(id bigint primary key, department_id bigint, deleted_millis bigint);
                insert into department values (1, 0), (2, 123);
                insert into employee values (10, 1, 0), (11, 1, 111), (20, 2, 0)
                """).execute());
        var client = clientBuilder(false, Department.class, Employee.class).build();
        var result = await(client.getEntities().deleteAll(Department.class, List.of(1L, 2L), DeleteMode.LOGICAL));
        assertEquals(1, result.getAffectedRowCount(Department.class));
        assertEquals(1, result.getAffectedRowCount(Employee.class));
        assertEquals(0, await(client.createDelete(DepartmentTable.$).execute()));
        var rows = await(observer.query("select deleted_millis from employee order by id").execute());
        var stamps = rows.stream().map(row -> row.getLong(0)).toList();
        assertTrue(stamps.getFirst() > 0);
        assertEquals(List.of(111L, 0L), stamps.subList(1, 3));
        assertEquals(0, await(client.deleteById(Department.class, 1L)).getTotalAffectedRowCount());
        assertEquals(3, await(client.deleteById(Department.class, 1L, DeleteMode.PHYSICAL)).getTotalAffectedRowCount());
        assertEquals(1, await(client.createDelete(EmployeeTable.$).setMode(DeleteMode.PHYSICAL).execute()));
        assertEquals(0, await(observer.query("select * from employee").execute()).size());
    }

    @Test
    void historicalParentsNeverTriggerASecondCascadeEvenWhenVisibleForQueries() throws Exception {
        await(observer.query("""
                create table department(id bigint primary key, deleted_millis bigint);
                create table employee(id bigint primary key, department_id bigint, deleted_millis bigint);
                insert into department values (1, 111);
                insert into employee values (7, 1, 0)
                """).execute());
        for (var behavior : List.of(LogicalDeletedBehavior.IGNORED, LogicalDeletedBehavior.REVERSED)) {
            var client = clientBuilder(false, Department.class, Employee.class)
                    .setLogicalDeletedBehavior(behavior).build();
            assertEquals(0, await(client.deleteById(Department.class, 1L)).getTotalAffectedRowCount());
            assertEquals(0, await(client.createDelete(DepartmentTable.$).execute()));
        }
        assertEquals(111L,
                await(observer.query("select deleted_millis from department").execute()).iterator().next().getLong(0));
        assertEquals(0L, await(observer.query("select deleted_millis from employee").execute()).iterator().next().getLong(0));
    }

    @Test
    void convertsTheLogicalMarkerWithTheSamePropertyProviderAsItsPredicate() throws Exception {
        await(observer.query("""
                create table bool_key_file(id bigint primary key, deleted integer);
                insert into bool_key_file values (1, 10), (2, 10)
                """).execute());
        var client = clientBuilder(false, BoolKeyFile.class)
                .setScalarProvider(BoolKeyFileProps.DELETED, new ScalarProvider<Boolean, Integer>() {
                    @Override
                    public Integer toSql(Boolean value) {
                        return value ? 12 : 10;
                    }

                    @Override
                    public Boolean toScalar(Integer value) {
                        return value == 12;
                    }
                }).build();
        assertEquals(1, await(client.deleteById(BoolKeyFile.class, 1L)).getTotalAffectedRowCount());
        assertEquals(1, await(client.createDelete(BoolKeyFileTable.$).execute()));
        assertEquals(2, await(observer.query("select id from bool_key_file where deleted = 12").execute()).size());
    }

    @Test
    void removesUnidirectionalLinksAtEitherEndpointBeforeTheEntity() throws Exception {
        await(observer.query("""
                create table issue_1434_user(id bigint primary key);
                create table issue_1434_department(id bigint primary key);
                create table issue_1434_user_department_mapping(
                    user_id bigint references issue_1434_user, department_id bigint references issue_1434_department
                );
                insert into issue_1434_department values (1), (2);
                insert into issue_1434_user values (7), (8);
                insert into issue_1434_user_department_mapping values (7, 1), (8, 1), (7, 2), (8, 2)
                """).execute());
        var client = clientBuilder(false, Issue1434Department.class, Issue1434User.class).build();
        var result = await(client.deleteById(Issue1434Department.class, 1L));
        assertEquals(1, result.getAffectedRowCount(Issue1434Department.class));
        assertEquals(2, result.getAffectedRowCount(Issue1434UserProps.DEPARTMENTS));
        assertEquals(3, result.getTotalAffectedRowCount());
        assertEquals(2, await(observer.query("select id from issue_1434_user").execute()).size());
        var user = Issue1434UserTable.$;
        assertEquals(2, await(client.createDelete(user).where(user.id().eq(7L)).execute()));
        var department = Issue1434DepartmentTable.$;
        assertEquals(0, await(client.createDelete(department).where(department.id().eq(1L)).execute()));
        var rows = await(observer.query("select * from issue_1434_user_department_mapping").execute());
        assertEquals(1, rows.size());
        assertEquals(8L, rows.iterator().next().getLong(0));
        assertEquals(2L, rows.iterator().next().getLong(1));
    }

    @Test
    void logicalEndpointDeletionArchivesOnlyLiveLinksAndPhysicalDeletionClearsAllReferences() throws Exception {
        await(observer.query("""
                create table post_2(id bigint primary key, deleted_uuid uuid);
                create table post2_item(id bigint primary key, post_id bigint references post_2, deleted_uuid uuid);
                create table post_2_category_2_mapping(
                    post_id bigint references post_2, category_id bigint, deleted_uuid uuid
                );
                insert into post_2 values (1, '00000000-0000-0000-0000-000000000000');
                insert into post2_item values (10, 1, '00000000-0000-0000-0000-000000000001');
                insert into post_2_category_2_mapping values
                  (1, 7, '00000000-0000-0000-0000-000000000001'), (1, 7, '00000000-0000-0000-0000-000000000000')
                """).execute());
        var client = clientBuilder(false, Post.class, Category.class, PostItem.class).build();
        var result = await(client.deleteById(Post.class, 1L));
        assertEquals(1, result.getAffectedRowCount(PostProps.CATEGORIES));
        assertEquals(1, result.getAffectedRowCount(CategoryProps.POSTS));
        assertEquals(2, result.getTotalAffectedRowCount());
        assertEquals(2, await(observer.query("""
                select * from post_2_category_2_mapping where deleted_uuid <> '00000000-0000-0000-0000-000000000000'
                """).execute()).size());
        assertEquals(1, await(observer.query("select * from post2_item where post_id = 1").execute()).size());
        var physical = await(client.deleteById(Post.class, 1L, DeleteMode.PHYSICAL));
        assertEquals(1, physical.getAffectedRowCount(PostItem.class));
        assertEquals(4, physical.getTotalAffectedRowCount());
        assertEquals(1, await(observer.query("select * from post2_item where post_id is null").execute()).size());
        assertEquals(0, await(observer.query("select * from post_2_category_2_mapping").execute()).size());
    }

    @Test
    void inverseCompositeIdKeepsOtherLinksWithTheSameFirstColumn() throws Exception {
        await(observer.query("""
                create table product(product_alpha text, product_beta text, primary key(product_alpha, product_beta));
                create table order_item_product_mapping(
                    fk_order_item_a int, fk_order_item_b int, fk_order_item_c int,
                    fk_product_alpha text, fk_product_beta text,
                    foreign key(fk_product_alpha, fk_product_beta) references product
                );
                insert into product values ('p','x'), ('p','y');
                insert into order_item_product_mapping values (1,2,3,'p','x'), (1,2,3,'p','y')
                """).execute());
        var client = clientBuilder(false, Order.class, OrderItem.class, Product.class).build();
        var id = ProductIdDraft.$.produce(d -> d.setAlpha("p").setBeta("x"));
        var result = await(client.deleteById(Product.class, id));
        assertEquals(1, result.getAffectedRowCount(OrderItemProps.PRODUCTS));
        assertEquals(1, result.getAffectedRowCount(ProductProps.ORDER_ITEMS));
        assertEquals(2, result.getTotalAffectedRowCount());
        var rows = await(observer.query("select fk_product_beta from order_item_product_mapping").execute());
        assertEquals(List.of("y"), rows.stream().map(row -> row.getString(0)).toList());
    }
}
