package io.github.flynndi.jimmer.reactive.spring.postgres.client;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.query.MutableQuery;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.exception.EmptyResultException;
import org.babyfish.jimmer.sql.exception.TooManyResultsException;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.babyfish.jimmer.sql.model.dto.FlatTreeNode;
import org.babyfish.jimmer.sql.runtime.TupleMapper;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactivePageSource;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import reactor.core.publisher.Mono;

class ReactorQueryTest extends PostgresTestSupport {

    private final SysUserTable user = SysUserTable.$;

    @Test
    void prebuiltQueryUsesTheTransactionOfEachSubscriptionWithoutReplayingConfiguration() {
        var statements = new AtomicInteger();
        var sql = client(factory, false, new R2dbcReactiveExecutor((c, statement, args) -> {
            statements.incrementAndGet();
            return ReactiveExecutor.DEFAULT.select(c, statement, args);
        }));
        var configured = new AtomicInteger();
        var t = TreeNodeTable.$;
        var root = sql.createQuery(t);
        MutableQuery query = root;
        query.whereIf(true, () -> {
            configured.incrementAndGet();
            return t.id().eq(1L);
        });
        var read = root.select(t.fetch(TreeNodeFetcher.$.name())).fetchOne();
        var probe = db.sql("select name from tree_node").mapValue(String.class).one()
                .flatMap(expected -> read.map(node -> {
                    assertEquals(expected, node.name());
                    return node.name();
                })).as(tx::transactional);
        assertEquals(0, statements.get());
        assertNotEquals(await(probe), await(probe));
        var concurrent = await(Mono.zip(probe, probe));
        assertNotEquals(concurrent.getT1(), concurrent.getT2());
        assertEquals(4, statements.get());
        assertEquals(1, configured.get());
    }

    @Test
    void concurrentSubscriptionsBindTheSameStreamToSeparateTransactions() {
        var sql = client(factory, false);
        var t = TreeNodeTable.$;
        var names = sql.createQuery(t).select(t.name());
        var rows = names.unionAll(sql.createQuery(t).select(t.name())).stream(1);

        // The view reports txid_current()/pg_backend_pid() for the executing connection.
        var identity = db.sql("select name from tree_node").mapValue(String.class).one();
        var first = identity.flatMap(expected -> rows.next().doOnNext(value -> assertEquals(expected, value)));
        var all = identity.flatMap(expected -> rows.collectList().map(values -> {
            assertEquals(List.of(expected, expected), values);
            return expected;
        }));
        var pair = await(Mono.zip(tx.transactional(first), tx.transactional(all)));
        var cancelled = pair.getT1().split("/");
        var completed = pair.getT2().split("/");
        assertNotEquals(cancelled[0], completed[0]);
        assertNotEquals(cancelled[1], completed[1]);
    }

    @Test
    void projectsGeneratedDtosTuplesAndMappedRows() {
        var sql = client(factory, false);
        var t = TreeNodeTable.$;
        var view = sql.createQuery(t).select(t.fetch(FlatTreeNode.class)).fetchOne();
        assertEquals(1L, await(view).getId());
        assertNull(await(view).getParentId());

        var root = sql.createQuery(user).groupBy(user.area()).having(user.id().count().gt(1L));
        Mono<Tuple2<String, Long>> pair = root.select(user.area(), user.id().count()).fetchOne();
        record Count(String area, long total) {
        }
        var mapped = root.select(new TupleMapper<Count>() {
            @Override
            public List<Selection<?>> getSelections() {
                return List.of(user.area(), user.id().count());
            }

            @Override
            public Count createTuple(Object[] row) {
                return new Count((String) row[0], (Long) row[1]);
            }
        }).fetchOne();
        await(db.sql("insert into sys_user(id, area) values (1, 'A'), (2, 'B'), (3, 'A')").then());
        assertEquals(new Tuple2<>("A", 2L), await(pair));
        assertEquals(new Count("A", 2L), await(mapped));
        assertEquals(new Count("A", 2L), await(mapped));
    }

    @Test
    void checksCardinalityBeforeAdaptingNullToEmptyCompletion() {
        var t = SysUserTable.$;
        var root = client(factory, false).createQuery(t).orderBy(t.id());
        var exists = root.exists();
        var query = root.select(t.description());
        var selectedExists = query.exists();
        var one = query.fetchOne();
        var first = query.fetchFirst();
        var optional = query.fetchOneOrNull();
        var optionalFirst = query.fetchFirstOrNull();
        var rows = query.execute();

        assertFalse(await(exists));
        assertFalse(await(selectedExists));
        assertEquals(List.of(), await(rows));
        assertNull(await(optional));
        assertNull(await(optionalFirst));
        assertThrows(EmptyResultException.class, () -> await(one));
        assertThrows(EmptyResultException.class, () -> await(first));

        await(db.sql("insert into sys_user(id, description) values (1, null)").then());
        assertTrue(await(exists));
        assertTrue(await(selectedExists));
        assertNull(await(one));
        assertNull(await(first));
        assertNull(await(optional));
        assertNull(await(optionalFirst));

        await(db.sql("insert into sys_user(id, description) values (2, 'second')").then());
        assertEquals(Arrays.asList(null, "second"), await(rows));
        assertThrows(TooManyResultsException.class, () -> await(one));
        assertThrows(TooManyResultsException.class, () -> await(optional));
        assertNull(await(first));
        assertNull(await(optionalFirst));
        assertEquals("second", await(query.offset(1).fetchFirst()));
    }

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
