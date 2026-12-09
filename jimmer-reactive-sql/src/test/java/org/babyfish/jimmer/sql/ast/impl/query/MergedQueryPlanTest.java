package org.babyfish.jimmer.sql.ast.impl.query;

import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.dialect.DefaultDialect;
import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.ast.query.TypedRootQuery;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.BookProps;
import org.babyfish.jimmer.sql.model.BookTable;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class MergedQueryPlanTest {

    @Test
    void bothBranchesUseOneParameterSequenceAndKeepTheirFilters() {
        var client = SqlTestClients.forPlanning(DefaultDialect.INSTANCE, null, new Filter<BookProps>() {
            @Override
            public void filter(FilterArgs<BookProps> args) {
                args.where(args.getTable().edition().eq(1));
            }
        });
        var book = BookTable.$;
        var first = MutableRootQueryImpl.forTable(client, book).where(book.name().eq("A")).select(book.name());
        var second = MutableRootQueryImpl.forTable(client, book).where(book.name().eq("B")).select(book.name());
        var query = TypedRootQuery.unionAll(first, second);
        var plan = QueryPlan.prepare(query);
        assertTrue(plan.sql().contains(" union all "), plan.sql());
        assertEquals(List.of("A", 1, "B", 1), plan.variables());
        assertEquals(IntStream.range(0, plan.sql().length())
                .filter(i -> plan.sql().charAt(i) == '?')
                .map(i -> i + 1).boxed().toList(), plan.variablePositions());
        assertEquals(4, plan.variablePositions().size());
        assertEquals(1, plan.selections().size());
        assertSame(ExecutionPurpose.QUERY, plan.purpose());
        assertEquals(plan, QueryPlan.prepare(query));

        var third = MutableRootQueryImpl.forTable(client, book).where(book.name().eq("C")).select(book.name());
        var nested = QueryPlan.prepare(TypedRootQuery.union(query, third));
        assertEquals(List.of("A", 1, "B", 1, "C", 1), nested.variables());
    }
}
