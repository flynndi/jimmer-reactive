package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.model.SysUserTable;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactivePageSource;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;

class PostgresReactorPageTest extends PostgresTestSupport {

    private final SysUserTable user = SysUserTable.$;

    @Test
    void countAndDataShareOneConnectionAndReverseOnlyTheTail() {
        var connections = new ArrayList<ReactiveConnection>();
        var transactions = new ArrayList<Boolean>();
        var statements = new ArrayList<String>();
        var sql = client(factory, false, new R2dbcReactiveExecutor((c, statement, args) -> {
            connections.add(c);
            transactions.add(c.isTransactionActive());
            statements.add(statement);
            return ReactiveExecutor.DEFAULT.select(c, statement, args);
        }));
        var ids = sql.createQuery(user).orderBy(user.id()).select(user.id());
        var tail = ids.setReverseSortOptimizationEnabled(true).fetchPage(2, 3);
        assertTrue(statements.isEmpty());
        var empty = await(tail);
        assertEquals(0, empty.getTotalRowCount());
        assertTrue(empty.getRows().isEmpty());
        assertEquals(1, statements.size());

        var seed = db.sql("insert into sys_user(id) select i from generate_series(1, 8) i").then();
        var page = await(tx.transactional(seed.then(tail)));
        assertEquals(8, page.getTotalRowCount());
        assertEquals(3, page.getTotalPageCount());
        assertEquals(List.of(7L, 8L), page.getRows());
        assertEquals(3, statements.size());
        assertSame(connections.get(1), connections.get(2));
        assertEquals(List.of(false, true, true), transactions);
        assertTrue(statements.get(1).contains("count("));
        assertTrue(statements.get(2).contains(" desc limit "), statements::toString);
        assertEquals(page, await(ids.setReverseSortOptimizationEnabled(false).fetchPage(2, 3)));
        assertTrue(statements.getLast().contains(" asc limit "), statements::toString);
    }

    @Test
    void reselectCountCustomPageAndSliceReuseTheSamePredicates() {
        var sql = client(factory, false);
        var query = sql.createQuery(user).where(user.id().le(3L)).orderBy(user.id()).select(user.account());
        var configured = new AtomicInteger();
        var ids = query.reselect(root -> {
            configured.incrementAndGet();
            return root.select(user.id());
        }).execute();
        record CustomPage(List<String> names, long count, ReactivePageSource source) {
        }
        var page = query.fetchPage(1, 2, CustomPage::new);
        var slice = query.fetchSlice(2, 0);
        var total = query.limit(1).fetchUnlimitedCount();
        assertTrue(await(ids).isEmpty());
        assertEquals(0L, await(total));
        assertTrue(await(slice).isTail());
        assertEquals(new CustomPage(List.of(), 0, new ReactivePageSource(1, 2)), await(page));

        await(db.sql("insert into sys_user(id, account) values (1,'a'), (2,'b'), (3,'c'), (4,'d')").then());
        assertEquals(List.of(1L, 2L, 3L), await(ids));
        assertEquals(1, configured.get());
        assertEquals(3L, await(total));
        assertEquals(4L, await(sql.createQuery(user).selectCount().fetchOne()));
        assertEquals(new CustomPage(List.of("c"), 3, new ReactivePageSource(1, 2)), await(page));
        var head = await(slice);
        assertEquals(List.of("a", "b"), head.getRows());
        assertTrue(head.isHead());
        assertFalse(head.isTail());
    }
}
