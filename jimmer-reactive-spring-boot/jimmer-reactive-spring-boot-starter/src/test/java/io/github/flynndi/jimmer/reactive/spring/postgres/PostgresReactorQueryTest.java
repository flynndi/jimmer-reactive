package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.junit.jupiter.api.Assertions.*;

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

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import reactor.core.publisher.Mono;

class PostgresReactorQueryTest extends PostgresTestSupport {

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
    void projectsGeneratedDtosTuplesAndMappedRows() {
        var sql = client(factory, false);
        var t = TreeNodeTable.$;
        var view = sql.createQuery(t).select(t.fetch(FlatTreeNode.class)).fetchOne();
        assertEquals(1L, await(view).getId());
        assertNull(await(view).getParentId());

        var user = SysUserTable.$;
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
}
