package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.DissociateAction.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.exception.CircularDeletionException;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.postgres.flat.*;
import io.github.flynndi.jimmer.reactive.vertx.model.save.Store;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBook;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookProps;
import io.vertx.pgclient.PgException;
import io.vertx.sqlclient.SqlConnection;

class PostgresCascadeDeleteTest extends PostgresSaveSupport {

    private final List<String> writes = new ArrayList<>();
    private final List<Integer> completed = new ArrayList<>();
    private final ReactiveExecutor recorder = new ReactiveExecutor() {
        @Override
        public CompletionStage<ReactiveResultSet> select(ReactiveConnection con, String sql, List<Object> args) {
            statements.add(sql);
            return DEFAULT.select(con, sql, args);
        }

        @Override
        public CompletionStage<Integer> update(ReactiveConnection con, String sql, List<Object> args) {
            writes.add(sql.toLowerCase(Locale.ROOT));
            return DEFAULT.update(con, sql, args).thenApply(count -> {
                completed.add(count);
                return count;
            });
        }
    };

    private ReactiveJSqlClient.Builder countries(boolean required) throws Exception {
        await(observer.query("""
                create table country(code bigint primary key, country_name text);
                create table province(id bigint primary key, province_name text, country_id bigint references country);
                create table city(id bigint primary key, province_id bigint not null references province);
                insert into country values (1, 'first'), (2, 'protected'), (3, 'other');
                insert into province values (10, 'north', 1), (11, 'south', 1), (20, 'north', 2), (30, 'east', 3);
                insert into city values (100, 10), (110, 11), (200, 20), (300, 30)
                """).execute());
        return clientBuilder(required, Country.class, Province.class, City.class).setExecutor(recorder);
    }

    @Test
    void defaultCheckReportsTheIncomingReferenceBeforeAnyWrite() throws Exception {
        await(observer.query("""
                insert into store(name) values ('owner');
                insert into store_book(name, store_id) values ('book', 101)
                """).execute());
        var client = clientBuilder(false, Store.class, StoreBook.class).setExecutor(recorder).build();
        var error = assertThrows(ExecutionException.class, () -> await(client.deleteById(Store.class, 101L)));
        var failure = assertInstanceOf(SaveException.CannotDissociateTarget.class, error.getCause());
        assertEquals(StoreBookProps.STORE.unwrap(), failure.getPath().getBackProp());
        assertTrue(writes.isEmpty(), writes::toString);
        assertEquals(List.of(101L), ids(observer, "select id from store"));
        assertEquals(List.of(101L), ids(observer, "select store_id from store_book"));
    }

    @Test
    void commandOverrideDetachesOnlyTheMatchingNullableForeignKeys() throws Exception {
        var command = countries(false).build().getEntities().deleteCommand(Country.class, 1L);
        assertThrows(IllegalArgumentException.class, () -> command.setDissociateAction(CityProps.PROVINCE, SET_NULL));
        assertTrue(statements.isEmpty() && writes.isEmpty());
        var detach = command.setDissociateAction(ProvinceProps.COUNTRY, SET_NULL);
        var check = command.setDissociateAction(CityProps.PROVINCE.unwrap(), CHECK);
        var failure = assertThrows(ExecutionException.class, () -> await(check.execute()));
        var path = assertInstanceOf(SaveException.CannotDissociateTarget.class, failure.getCause()).getPath();
        assertEquals(CityProps.PROVINCE.unwrap(), path.getBackProp());
        assertEquals(ProvinceProps.COUNTRY.unwrap(), path.getParent().getBackProp());
        assertTrue(writes.isEmpty(), writes::toString);

        var result = await(detach.execute());
        assertEquals(3, result.getTotalAffectedRowCount());
        assertEquals(2, result.getAffectedRowCount(Province.class));
        assertEquals(1, result.getAffectedRowCount(Country.class));
        assertEquals(0, result.getAffectedRowCount(City.class));
        assertEquals(List.of(10L, 11L), ids(observer, "select id from province where country_id is null order by id"));
        assertEquals(List.of(2L, 3L), ids(observer, "select code from country order by code"));
        assertEquals(4, ids(observer, "select id from city").size());
    }

    @Test
    void failedRootDeleteRollsBackTheCompletedSetNull() throws Exception {
        var client = countries(true).build();
        await(observer.query("""
                create table bookmark(country_id bigint references country);
                insert into bookmark values (1)
                """).execute());
        var writer = await(pool.getConnection());
        try {
            var tx = await(writer.begin());
            try {
                var error = assertThrows(ExecutionException.class, () -> await(client.withConnection(
                        new VertxReactiveConnection(writer), bound -> bound.getEntities().deleteCommand(Country.class, 1L)
                                .setDissociateAction(ProvinceProps.COUNTRY, SET_NULL).execute())));
                assertEquals("23503", assertInstanceOf(PgException.class, error.getCause()).getSqlState());
                assertEquals(List.of(2), completed);
                assertNotNull(writer.transaction());
            } finally {
                await(tx.rollback());
            }
        } finally {
            await(writer.close());
        }
        assertEquals(List.of(10L, 11L), ids(observer, "select id from province where country_id = 1 order by id"));
    }

    @Test
    void deletesGrandchildrenBeforeTheirParentsAndCountsEachTable() throws Exception {
        var result = await(countries(false).build().deleteByIds(Country.class, List.of(1L, 1L, 999L)));
        assertEquals(5, result.getTotalAffectedRowCount());
        assertEquals(2, result.getAffectedRowCount(City.class));
        assertEquals(2, result.getAffectedRowCount(Province.class));
        assertEquals(1, result.getAffectedRowCount(Country.class));
        assertEquals(3, writes.size(), writes::toString);
        assertTrue(writes.get(0).startsWith("delete from city "), writes::toString);
        assertTrue(writes.get(1).startsWith("delete from province "), writes::toString);
        assertTrue(writes.get(2).startsWith("delete from country "), writes::toString);
        assertEquals(List.of(200L, 300L), ids(observer, "select id from city order by id"));
    }

    private ReactiveJSqlClient treeClient() throws Exception {
        await(observer.query("create table tree_node(node_id bigint primary key, parent_id bigint references tree_node)")
                .execute());
        return clientBuilder(false, TreeNode.class).setExecutor(recorder).build();
    }

    @Test
    void deletesThreeLevelsOfOneBranchAndPreservesItsParentAndSiblingBranch() throws Exception {
        var client = treeClient();
        await(observer.query("""
                insert into tree_node values (9, null), (1, 9), (2, 1), (3, 2), (4, 2), (8, 9), (7, 8)
                """).execute());
        var result = await(client.deleteById(TreeNode.class, 1L));
        assertEquals(4, result.getTotalAffectedRowCount());
        assertEquals(4, result.getAffectedRowCount(TreeNode.class));
        assertEquals(List.of(7L, 8L, 9L), ids(observer, "select node_id from tree_node order by node_id"));
        assertEquals(List.of(8L, 9L), ids(observer, "select parent_id from tree_node where node_id < 9 order by node_id"));
    }

    @Test
    void rejectsARecursiveDeleteCycleBeforeWriting() throws Exception {
        var client = treeClient();
        await(observer.query("insert into tree_node values (1, 2), (2, 1)").execute());
        var error = assertThrows(ExecutionException.class, () -> await(client.deleteById(TreeNode.class, 1L)));
        var cycle = assertInstanceOf(CircularDeletionException.class, error.getCause());
        assertEquals(1L, cycle.getId());
        assertEquals("<root>.childNodes.childNodes", cycle.getPath().toString());
        assertTrue(writes.isEmpty(), writes::toString);
        assertEquals(List.of(1L, 2L), ids(observer, "select node_id from tree_node order by node_id"));
    }

    @Test
    void targetFilterParticipatesInTheConditionThatSelectsParents() throws Exception {
        var client = countries(false).addFilters(new Filter<CityProps>() {
            @Override
            public void filter(FilterArgs<CityProps> args) {
                args.where(args.getTable().id().eq(200L));
            }
        }).build();
        var table = ProvinceTable.$;
        int changed = await(client.createDelete(table).where(table.cities(c -> c.id().ge(100L))).execute());
        assertEquals(2, changed);
        assertEquals(List.of(10L, 11L, 30L), ids(observer, "select id from province order by id"));
        assertEquals(List.of(100L, 110L, 300L), ids(observer, "select id from city order by id"));
    }

    @Test
    void conditionalDeleteFiltersRootIdsThenCascadesOnTheSameConnection() throws Exception {
        var client = countries(true).addFilters(new Filter<CountryProps>() {
            @Override
            public void filter(FilterArgs<CountryProps> args) {
                args.where(args.getTable().countryName().ne("protected"));
            }
        }).build();
        var writer = await(pool.getConnection());
        try {
            var tx = await(writer.begin());
            try {
                var connection = new VertxReactiveConnection(writer);
                var table = CountryTable.$;
                int changed = await(client.withConnection(connection, bound -> bound.createDelete(table)
                        .where(table.provinces(p -> p.provinceName().eq("north"))).execute()));
                // The non-matching province of the selected country must be removed too.
                assertEquals(5, changed);
                assertTrue(statements.getFirst().toLowerCase(Locale.ROOT).contains("for update"), statements::toString);
                assertEquals(List.of(2L, 3L), ids(writer, "select code from country order by code"));
                assertEquals(List.of(200L, 300L), ids(writer, "select id from city order by id"));
                assertEquals(List.of(1L, 2L, 3L), ids(observer, "select code from country order by code"));
                writes.clear();
                int empty = await(client.withConnection(connection, bound -> bound.createDelete(table)
                        .where(table.id().eq(2L)).execute()));
                assertEquals(0, empty);
                assertTrue(writes.isEmpty(), writes::toString);
            } finally {
                await(tx.rollback());
            }
        } finally {
            await(writer.close());
        }
        assertEquals(List.of(100L, 110L, 200L, 300L), ids(observer, "select id from city order by id"));
    }

    private static List<Long> ids(SqlConnection connection, String sql) throws Exception {
        return await(connection.query(sql).execute()).stream().map(row -> row.getLong(0)).toList();
    }
}
