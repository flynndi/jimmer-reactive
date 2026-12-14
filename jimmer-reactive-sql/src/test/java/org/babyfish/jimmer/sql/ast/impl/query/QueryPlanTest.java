package org.babyfish.jimmer.sql.ast.impl.query;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import org.babyfish.jimmer.sql.JoinType;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.impl.AstContext;
import org.babyfish.jimmer.sql.ast.impl.render.AbstractSqlBuilder.ScopeType;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.dialect.DefaultDialect;
import org.babyfish.jimmer.sql.dialect.OracleDialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.BookProps;
import org.babyfish.jimmer.sql.model.BookStoreTable;
import org.babyfish.jimmer.sql.model.BookTable;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.SqlBuilder;
import org.babyfish.jimmer.sql.runtime.TupleMapper;
import org.junit.jupiter.api.Test;

public class QueryPlanTest {

    private static ReactiveJSqlClientImplementor client() {
        return SqlTestClients.forPlanning();
    }

    private static final String SQL = "select tb_1_.NAME, tb_2_.NAME from BOOK tb_1_ " +
            "inner join BOOK_STORE tb_2_ on tb_1_.STORE_ID = tb_2_.ID " +
            "where tb_1_.NAME = ? and tb_1_.EDITION = ?";

    private static final String TITLE = "Learning GraphQL";

    private ConfigurableRootQuery<BookTable, Tuple2<String, String>> query() {
        BookTable book = BookTable.$;
        var client = SqlTestClients.forPlanning(DefaultDialect.INSTANCE, null, new Filter<BookProps>() {
            @Override
            public void filter(FilterArgs<BookProps> args) {
                args.where(args.getTable().edition().eq(1));
            }
        });
        return MutableRootQueryImpl.forTable(client, book)
                .where(book.name().eq(TITLE))
                .select(book.name(), book.store().name());
    }

    @Test
    public void prepareWithoutConnection() {
        var query = (ConfigurableRootQueryImpl<?, ?>) query();
        var client = query.getMutableQuery().getSqlClient();
        var builder = new SqlBuilder(new AstContext(client));
        query.renderPreparedSql(builder);
        var result = builder.build();
        assertEquals(SQL, result.get_1());
        assertEquals(List.of(TITLE, 1), result.get_2());
        assertNull(result.get_3());
    }

    @Test
    public void repeatedPreparationPreservesFiltersAndMetadata() {
        var query = query();
        var plan = QueryPlan.prepare(query);
        assertEquals(SQL, plan.sql());
        assertEquals(List.of(TITLE, 1), plan.variables());
        assertEquals(((TypedQueryImplementor) query).getSelections(), plan.selections());
        assertNull(plan.tupleCreator());
        assertSame(ExecutionPurpose.QUERY, plan.purpose());
        assertNull(plan.forUpdate());
        assertEquals(plan, QueryPlan.prepare(query));
        assertThrows(UnsupportedOperationException.class, plan.selections()::clear);
        assertThrows(UnsupportedOperationException.class, plan.variablePositions()::clear);

        var locked = QueryPlan.prepare(query.forUpdate());
        assertEquals(new ForUpdate(null, null), locked.forUpdate());
        assertTrue(locked.sql().endsWith(" for update"));
    }

    @Test
    public void snapshotsNullableBindings() {
        var variables = new ArrayList<>();
        variables.add(null);
        var plan = new QueryPlan<>("select ?", variables, List.of(8), List.of(BookTable.$.id()),
                null, ExecutionPurpose.QUERY, null);
        variables.clear();
        assertNull(plan.variables().get(0));
        assertThrows(UnsupportedOperationException.class, plan.variables()::clear);
    }

    @Test
    public void preservesCustomTupleCreator() {
        var book = BookTable.$;
        var mapper = new TupleMapper<String>() {
            @Override
            public List<Selection<?>> getSelections() {
                return List.of(book.name(), book.edition());
            }

            @Override
            public String createTuple(Object[] args) {
                return args[0] + " #" + args[1];
            }
        };
        var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client(), book).select(mapper));
        assertSame(mapper, plan.tupleCreator());
    }

    @Test
    public void onlyRecordsBindingsAndIncludesDialectSuffixes() {
        var client = SqlTestClients.forPlanning(new DefaultDialect() {
            @Override
            public String jdbcParameter(Class<?> sqlType) {
                return sqlType == String.class ? "?::jsonb" : "?";
            }
        }, null);
        var ctx = new AstContext(client);
        var builder = SqlBuilder.withVariablePositions(ctx);
        builder.sql("select '?', doc ? 'key', ").variable("{}").sql(" /* ? */, ").variable(7).sql(" -- ?");
        var result = builder.build();
        String first = "select '?', doc ? 'key', ?::jsonb";
        String second = first + " /* ? */, ?";
        assertEquals(second + " -- ?", result.get_1());
        assertEquals(List.of("{}", 7), result.get_2());
        assertEquals(List.of(first.length(), second.length()), result.get_3());
    }

    @Test
    public void simpleFormatterRecordsBindPositions() {
        var plan = QueryPlan.prepare(query());
        assertEquals(SQL, plan.sql());
        assertEquals(List.of(SQL.indexOf('?') + 1, SQL.length()), plan.variablePositions());
    }

    @Test
    public void nestedPaginationKeepsBindingOrder() {
        var client = client();
        var book = BookTable.$;
        var store = BookStoreTable.$;
        var ids = client.createSubQuery(store)
                .where(store.name().eq("MANNING"))
                .select(store.id())
                .limit(3, 4);
        var query = MutableRootQueryImpl.forTable(client, book)
                .where(book.edition().eq(2), book.store().id().in(ids), book.name().eq(TITLE))
                .select(book.id())
                .limit(5, 6);
        var count = QueryPlan.unlimitedCount(query);
        assertEquals(List.of(2, "MANNING", 3, 4L, TITLE), count.variables());
        assertPositions(count);
        var plan = QueryPlan.prepare(query);
        assertEquals(List.of(2, "MANNING", 3, 4L, TITLE, 5, 6L), plan.variables());
        assertPositions(plan);
    }

    @Test
    public void paginationPrefixShiftsOriginalBindings() {
        var client = SqlTestClients.forPlanning(new OracleDialect(), null);
        var book = BookTable.$;
        var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, book)
                .where(book.name().eq(TITLE)).select(book.id()).limit(3, 4));
        assertTrue(plan.sql().startsWith("select * from (select core__.*, rownum rn__ from ("), plan.sql());
        assertTrue(plan.sql().endsWith(") core__ where rownum <= ?) limited__ where rn__ > ?"), plan.sql());
        assertEquals(List.of(TITLE, 7L, 4L), plan.variables());
        assertPositions(plan);
    }

    @Test
    public void oracleSplitsLongInListsBeforeApplyingTheFirstPageLimit() {
        var client = SqlTestClients.forPlanning(new OracleDialect(), null);
        var book = BookTable.$;
        var editions = IntStream.rangeClosed(1, 1001).boxed().toList();
        var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, book)
                .where(book.edition().in(editions)).select(book.name()).limit(5));
        assertTrue(plan.sql().contains("?) or tb_1_.EDITION in (?)"), plan.sql());
        assertTrue(plan.sql().endsWith(") core__ where rownum <= ?"), plan.sql());
        assertFalse(plan.sql().contains("rn__"));
        assertEquals(editions, plan.variables().subList(0, 1001));
        assertEquals(5L, plan.variables().getLast());
        assertPositions(plan);
    }

    // These fixtures contain no literal question marks.
    private static void assertPositions(QueryPlan<?> plan) {
        List<Integer> ends = new ArrayList<>();
        for (int i = 0; i < plan.sql().length(); i++) {
            if (plan.sql().charAt(i) == '?') {
                ends.add(i + 1);
            }
        }
        assertEquals(plan.variables().size(), ends.size());
        assertEquals(ends, plan.variablePositions(), plan.sql());
    }

    @Test
    public void temporaryFragmentKeepsBindingPositions() {
        var client = client();
        var builder = SqlBuilder.withVariablePositions(new AstContext(client));
        builder.enter(ScopeType.SELECT);
        builder.appendTempBuilder(builder.createTempBuilder().variable(7)).leave();
        var result = builder.build();
        assertEquals(List.of(7), result.get_2());
        assertEquals(List.of(result.get_1().indexOf('?') + 1), result.get_3());
    }

    @Test
    public void existenceKeepsOnlyJoinsThatAffectWhichRowsExist() {
        var book = BookTable.$;
        for (var join : List.of(JoinType.LEFT, JoinType.INNER)) {
            var probe = MutableRootQueryImpl.forTable(client(), book).orderBy(book.store(join).name())
                    .select(Expression.constant(1)).limit(1);
            var plan = QueryPlan.prepare(probe, QueryRenderMode.WITHOUT_ROOT_SORTING);
            String storeJoin = join == JoinType.INNER ? " inner join BOOK_STORE tb_2_ on tb_1_.STORE_ID = tb_2_.ID" : "";
            assertEquals("select 1 from BOOK tb_1_" + storeJoin + " limit ?", plan.sql());
            assertEquals(List.of(1), plan.variables());
        }
    }
}
