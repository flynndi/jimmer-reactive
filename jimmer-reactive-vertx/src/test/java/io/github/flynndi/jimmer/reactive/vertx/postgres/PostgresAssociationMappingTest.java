package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.stream.IntStream;

import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.model.embedded.*;
import org.babyfish.jimmer.sql.model.middle.*;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.issue1125.SysPerm;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.issue1125.SysPermProps;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.issue1125.SysRole;

class PostgresAssociationMappingTest extends PostgresSaveSupport {

    private final List<List<Object>> bindings = new ArrayList<>();

    private ReactiveJSqlClient.Builder builder(Class<?>... types) {
        return clientBuilder(false, types).setExecutor(new ReactiveExecutor() {
            @Override
            public CompletionStage<ReactiveResultSet> select(ReactiveConnection con, String sql, List<Object> args) {
                return DEFAULT.select(con, sql, args);
            }

            @Override
            public CompletionStage<Integer> update(ReactiveConnection con, String sql, List<Object> args) {
                bindings.add(args);
                return DEFAULT.update(con, sql, args);
            }
        });
    }

    private ReactiveJSqlClient.Builder middleBuilder() {
        return builder(Shop.class, Customer.class, Vendor.class, Card.class);
    }

    private List<List<Object>> rows(String sql) throws Exception {
        var result = new ArrayList<List<Object>>();
        for (var row : await(observer.query(sql).execute())) {
            result.add(IntStream.range(0, row.size()).mapToObj(row::getValue).toList());
        }
        return result;
    }

    @Test
    void compositeIdsPreserveColumnOrderAndPairingAcrossReplacementAndDeletion() throws Exception {
        await(observer.query("""
                create table order_item_product_mapping(
                    fk_order_item_a int, fk_order_item_b int, fk_order_item_c int,
                    fk_product_alpha text, fk_product_beta text,
                    primary key(fk_order_item_a, fk_order_item_b, fk_order_item_c, fk_product_alpha, fk_product_beta)
                )
                """).execute());
        var client = builder(Order.class, OrderItem.class, Product.class).build();
        var links = client.getAssociations(OrderItemProps.PRODUCTS);
        var first = OrderItemIdDraft.$.produce(d -> d.setA(1).setB(2).setC(3));
        var second = OrderItemIdDraft.$.produce(d -> d.setA(1).setB(2).setC(4));
        var x = ProductIdDraft.$.produce(d -> d.setAlpha("p").setBeta("x"));
        var y = ProductIdDraft.$.produce(d -> d.setAlpha("p").setBeta("y"));
        var z = ProductIdDraft.$.produce(d -> d.setAlpha("p").setBeta("z"));

        assertEquals(1, await(links.insert(first, x)));
        assertEquals(List.of(1, 2, 3, "p", "x"), bindings.getLast());
        assertEquals(1, await(links.reverse().insert(y, first)));
        assertEquals(List.of("p", "y", 1, 2, 3), bindings.getLast());
        assertEquals(2, await(links.insertAll(List.of(second), List.of(x, y))));
        assertEquals(2, await(links.replaceAll(List.of(first), List.of(y, z))));
        String query = "select * from order_item_product_mapping order by fk_order_item_c, fk_product_beta";
        assertEquals(List.of(
                List.of(1, 2, 3, "p", "y"), List.of(1, 2, 3, "p", "z"),
                List.of(1, 2, 4, "p", "x"), List.of(1, 2, 4, "p", "y")), rows(query));
        assertEquals(2, await(links.deleteAll(List.of(new Tuple2<>(first, y), new Tuple2<>(second, x)))));
        assertEquals(List.of(List.of(1, 2, 3, "p", "z"), List.of(1, 2, 4, "p", "y")), rows(query));
    }

    @Test
    void propertyScalarProviderOnlyConvertsItsOwnEndpointInBothDirections() throws Exception {
        await(observer.query("""
                create table customer_card_mapping(customer_id text, card_id bigint, primary key(customer_id, card_id))
                """).execute());
        var client = middleBuilder().setScalarProvider(CustomerProps.ID, new ScalarProvider<Long, String>() {
            @Override
            public String toSql(Long value) {
                return "customer-" + value;
            }

            @Override
            public Long toScalar(String value) {
                return Long.valueOf(value.substring("customer-".length()));
            }
        }).build();
        var links = client.getAssociations(CustomerProps.CARDS);
        assertEquals(1, await(links.insert(2, 7L)));
        assertThrows(IllegalArgumentException.class, () -> links.deleteCommand(2.9D, 7L));
        var tooLarge = BigInteger.ONE.shiftLeft(64).add(BigInteger.TWO);
        assertThrows(IllegalArgumentException.class, () -> links.reverse().deleteCommand(7L, tooLarge));
        assertEquals(1, bindings.size());
        assertEquals(List.of("customer-2", 7L), bindings.getLast());
        assertEquals(1, await(links.reverse().insert(8L, 2L)));
        assertEquals(List.of(8L, "customer-2"), bindings.getLast());
        assertEquals(1, await(links.replace(2L, 8L)));
        String query = "select customer_id, card_id from customer_card_mapping";
        assertEquals(List.of(List.of("customer-2", 8L)), rows(query));
        assertEquals(1, await(links.reverse().delete(8L, 2L)));
        assertTrue(rows(query).isEmpty());
    }

    @Test
    void aLateConversionFailureCannotRunTheReplacementDelete() {
        var client = middleBuilder().setDefaultBatchSize(1)
                .setScalarProvider(CustomerProps.ID, new ScalarProvider<Long, String>() {
                    @Override
                    public String toSql(Long value) {
                        if (value == 2L)
                            throw new IllegalArgumentException("invalid customer");
                        return value.toString();
                    }

                    @Override
                    public Long toScalar(String value) {
                        return Long.valueOf(value);
                    }
                }).build();
        var links = client.getAssociations(CustomerProps.CARDS);
        var failed = links.replaceAll(List.of(1L, 2L), List.of(7L)).toCompletableFuture();
        assertInstanceOf(org.babyfish.jimmer.sql.exception.ExecutionException.class, failed.exceptionNow());
        assertTrue(bindings.isEmpty());
    }

    @Test
    void nullableDeletionMarkerMatchesOnlyTheLiveLink() throws Exception {
        await(observer.query("""
                create table issue1125_mp_role_perm(
                    perm_id bigint, role_id bigint, deleted_at timestamp,
                    unique nulls not distinct(perm_id, role_id, deleted_at)
                )
                """).execute());
        await(observer.query("insert into issue1125_mp_role_perm values (1, 7, '2024-01-01')").execute());
        var links = builder(SysPerm.class, SysRole.class).build().getAssociations(SysPermProps.ROLES);
        assertEquals(1, await(links.insertIfAbsent(1L, 7L)));
        assertEquals(0, await(links.insertIfAbsent(1L, 7L)));
        assertEquals(1, await(links.delete(1L, 7L)));
        assertEquals(List.of(List.of(true)), rows("select deleted_at is not null from issue1125_mp_role_perm"));
    }

    @Test
    void filteredRelationsShareIdsWithoutAffectingEachOtherOrHistoricalRows() throws Exception {
        await(observer.query("""
                create table shop_customer_mapping(
                    shop_id bigint, customer_id bigint, deleted_millis bigint, type varchar(8),
                    primary key(shop_id, customer_id, deleted_millis, type)
                )
                """).execute());
        await(observer.query("insert into shop_customer_mapping values (1, 7, 42, 'ORDINARY')").execute());
        var client = middleBuilder().build();
        assertThrows(IllegalArgumentException.class, () -> client.getAssociations(ShopProps.CUSTOMERS));
        var ordinary = client.getAssociations(ShopProps.ORDINARY_CUSTOMERS);
        var vip = client.getAssociations(ShopProps.VIP_CUSTOMERS);
        assertEquals(1, await(vip.insert(1L, 7L)));
        assertEquals(1, await(ordinary.insertIfAbsent(1L, 7L)));
        assertEquals(0, await(ordinary.insertIfAbsent(1L, 7L)));
        var history = List.of(1L, 7L, 42L, "ORDINARY");
        var other = List.of(1L, 7L, 0L, "VIP");
        String query = "select * from shop_customer_mapping order by customer_id, deleted_millis, type";
        assertEquals(2, await(ordinary.replace(1L, 8L)));
        assertEquals(List.of(other, history, List.of(1L, 8L, 0L, "ORDINARY")), rows(query));
        assertEquals(0, await(ordinary.delete(1L, 7L)));
        assertEquals(1, await(ordinary.insertIfAbsent(1L, 7L)));
        assertEquals(1, await(ordinary.delete(1L, 7L)));
        assertEquals(List.of(other, history, List.of(1L, 8L, 0L, "ORDINARY")), rows(query));
        assertEquals(1, await(vip.reverse().delete(7L, 1L)));
        assertEquals(List.of(history, List.of(1L, 8L, 0L, "ORDINARY")), rows(query));
    }
}
