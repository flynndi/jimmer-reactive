package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.UUID;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.exception.DatabaseValidationException;
import org.babyfish.jimmer.sql.meta.DefaultDatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.model.embedded.Order;
import org.babyfish.jimmer.sql.model.embedded.OrderItem;
import org.babyfish.jimmer.sql.model.embedded.Product;
import org.babyfish.jimmer.sql.model.hr.Department;
import org.babyfish.jimmer.sql.model.hr.Employee;
import org.babyfish.jimmer.sql.runtime.DefaultDatabaseNamingStrategy;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.ReactiveDatabaseValidators;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.Book;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.validation.*;
import io.vertx.core.Future;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;

class PostgresDatabaseValidationTest extends PostgresTestSupport {

    private final String schema = "jr_" + UUID.randomUUID().toString().replace("-", "");
    private SqlConnection connection;
    private Transaction transaction;

    @BeforeEach
    void createSchema() throws Exception {
        connection = await(pool.getConnection());
        transaction = await(connection.begin());
        sql("create schema " + schema + "; set local search_path to " + schema);
    }

    @AfterEach
    void rollbackSchema() throws Exception {
        try {
            if (transaction != null)
                await(transaction.rollback());
        } finally {
            if (connection != null)
                await(connection.close());
        }
    }

    @Test
    void resolvesSearchPathExplicitSchemaAndQuotedNamesOnTheBorrowedConnection() throws Exception {
        var first = schema + "_first";
        sql("""
                create table book(id bigint primary key, name text not null);
                create schema %1$s;
                create table %1$s.book(id bigint primary key);
                create table %1$s."Case.Book"(id bigint primary key, "BookName" text not null);
                set local search_path to %1$s, %2$s
                """.formatted(first, schema));
        var visible = builder(Book.class).build();
        var missing = failure(ReactiveDatabaseValidators.validate(visible, connection));
        assertEquals(1, missing.getItems().size());
        assertEquals("name", missing.getItems().getFirst().getProp().getName());
        assertTrue(missing.getMessage().contains(first + ".book"));
        var explicit = builder(Book.class).setDatabaseSchemaStrategy(new DefaultDatabaseSchemaStrategy(schema)).build();
        await(ReactiveDatabaseValidators.validate(explicit, connection));
        var quoted = builder(Book.class).setDatabaseNamingStrategy(new DefaultDatabaseNamingStrategy(true) {
            @Override
            public String tableName(ImmutableType type) {
                return "\"Case.Book\"";
            }

            @Override
            public String columnName(ImmutableProp prop) {
                return prop.isId() ? "id" : "\"BookName\"";
            }
        }).build();
        await(ReactiveDatabaseValidators.validate(quoted, connection));
        sql("set local search_path to " + schema);
        await(ReactiveDatabaseValidators.validate(visible, connection));
        var missingTable = failure(ReactiveDatabaseValidators.validate(quoted, connection));
        assertTrue(missingTable.getMessage().contains("Missing table \"Case.Book\""));
    }

    @Test
    void checksNotNullOnBothTheColumnAndItsDomain() throws Exception {
        sql("""
                create domain book_name as text not null;
                create table book(id bigint primary key, name book_name)
                """);
        var client = builder(Book.class).build();
        await(ReactiveDatabaseValidators.validate(client, connection));

        sql("alter domain book_name drop not null");
        var error = failure(ReactiveDatabaseValidators.validate(client, connection));
        assertEquals(1, error.getItems().size());
        assertTrue(error.getMessage().contains("Book.name: Expected NOT NULL"), error::getMessage);

        sql("alter table book alter column name set not null");
        await(ReactiveDatabaseValidators.validate(client, connection));
    }

    @Test
    void ignoresFormulaAndIdViewAndCollectsPhysicalColumnDifferences() throws Exception {
        sql("""
                create table department(id bigint primary key, name text, deleted_millis bigint not null);
                create table employee(id bigint primary key, name text not null,
                                      deleted_millis bigint not null, department_id bigint)
                """);
        var client = builder(Department.class, Employee.class).build();
        var error = failure(ReactiveDatabaseValidators.validate(client, connection));
        assertEquals(2, error.getItems().size());
        assertTrue(error.getMessage().contains("Department.name: Expected NOT NULL"));
        assertTrue(error.getMessage().contains("Employee.gender: Missing column"));
        sql("""
                alter table department alter column name set not null;
                alter table employee add column gender text not null
                """);
        await(ReactiveDatabaseValidators.validate(client, connection));
    }

    @Test
    void ignoresOptedOutMappingsAndVirtualKeysButChecksActualReferencedRelation() throws Exception {
        var other = schema + "_other";
        sql("""
                create schema %1$s;
                create table %1$s.validation_store(id bigint primary key);
                create table validation_store(id bigint primary key, code bigint not null);
                create table validation_ignored_id(other bigint);
                create table validation_book(id bigint primary key, fake_store_id bigint, ignored_target_id bigint not null,
                    store_id bigint not null constraint wrong_store references %1$s.validation_store);
                create table validation_book_store_mapping(book_id bigint references validation_book,
                    store_id bigint references validation_store, primary key(book_id, store_id))
                """.formatted(other));
        var entities = new EntityManager(ValidationStore.class, ValidationBook.class, ValidationIgnoredStore.class,
                ValidationIgnoredId.class);
        var strategy = ((ReactiveJSqlClientImplementor) builder(Book.class).build()).getMetadataStrategy();
        var error = failure(ReactiveDatabaseValidators.validate(entities, "database-validation", strategy, connection));
        assertEquals(1, error.getItems().size());
        assertEquals("store", error.getItems().getFirst().getProp().getName());
        assertTrue(error.getMessage().contains("wrong_store referencing " + other + ".validation_store"));
        sql("""
                alter table validation_book drop constraint wrong_store;
                alter table validation_book add foreign key(store_id) references validation_store
                """);
        await(ReactiveDatabaseValidators.validate(entities, "database-validation", strategy, connection));
    }

    @Test
    void matchesCompositeColumnPairsAndChecksBothSidesOfAMiddleTableOnce() throws Exception {
        sql("""
                create table order_(order_x text, order_y text, name text not null, primary key(order_y, order_x));
                create table order_item(order_item_a int, order_item_b int, order_item_c int, name text not null,
                    fk_order_x text, fk_order_y text, primary key(order_item_a, order_item_b, order_item_c),
                    constraint order_fk foreign key(fk_order_x, fk_order_y) references order_(order_x, order_y));
                create table product(product_alpha text, product_beta text, name text not null,
                    primary key(product_alpha, product_beta));
                create table order_item_product_mapping(fk_order_item_a int, fk_order_item_b int, fk_order_item_c int,
                    fk_product_alpha text, fk_product_beta text,
                    primary key(fk_order_item_a, fk_order_item_b, fk_order_item_c, fk_product_alpha, fk_product_beta),
                    foreign key(fk_order_item_a, fk_order_item_b, fk_order_item_c) references order_item,
                    constraint product_fk foreign key(fk_product_alpha, fk_product_beta) references product)
                """);
        var client = builder(Order.class, OrderItem.class, Product.class)
                .setDatabaseSchemaStrategy(new DefaultDatabaseSchemaStrategy(schema)).build();
        await(ReactiveDatabaseValidators.validate(client, connection));
        sql("""
                alter table order_item drop constraint order_fk;
                alter table order_item add foreign key(fk_order_x, fk_order_y) references order_(order_y, order_x);
                alter table order_item_product_mapping drop constraint product_fk;
                alter table product rename column product_beta to another_column
                """);
        var error = failure(ReactiveDatabaseValidators.validate(client, connection));
        assertEquals(4, error.getItems().size(), error.getMessage());
        assertTrue(error.getMessage().contains("fk_order_x=order_y"));
        assertTrue(error.getMessage().contains("Expected primary key"));
        assertTrue(error.getMessage().contains("Product.id: Missing column"));
        assertEquals(1, error.getItems().stream()
                .filter(item -> item.getMessage().contains("order_item_product_mapping")).count());
    }

    private ReactiveJSqlClient.Builder builder(Class<?>... types) {
        return ReactiveJSqlClient.newBuilder()
                .setDialect(new VertxPostgresDialect())
                .setForeignKeyEnabledByDefault(true)
                .setEntityManager(new EntityManager(types))
                .setConnectionManager(VertxReactiveConnection.manager(pool));
    }

    private void sql(String statement) throws Exception {
        await(connection.query(statement).execute());
    }

    private static DatabaseValidationException failure(Future<Void> result) {
        var error = assertThrows(ExecutionException.class, () -> await(result));
        assertSame(error.getCause(), result.cause());
        return assertInstanceOf(DatabaseValidationException.class, result.cause());
    }
}
