package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.tuple.Tuple3;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.runtime.TupleMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.ReactorMutableInsert;
import reactor.core.publisher.Mono;

class PostgresReactorInsertTest extends PostgresTestSupport {

    private final SysUserTable user = SysUserTable.$;

    @BeforeEach
    void seedSourceAndOneConflict() {
        await(db.sql("""
                insert into sys_user(id, account, description)
                values (1,'a','source'), (2,'b',null), (11,'existing','keep')
                """).then());
    }

    private ReactorMutableInsert<?> copies(ReactorJSqlClient sql) {
        var source = sql.createBaseQuery(user).where(user.id().le(2L))
                .addSelect(user.id().plus(10L)).addSelect(user.account().concat("-copy")).asBaseTable();
        return sql.createInsert(user, source)
                .set(user.id(), source.get_1()).set(user.account(), source.get_2())
                .onConflictDoNothing(user.id());
    }

    @Test
    void upsertSeesTheCurrentSourceAndRollsBackBothBranchesTogether() {
        var sql = client(factory, true);
        var source = sql.createBaseQuery(user).where(user.id().le(2L))
                .addSelect(user.id().plus(10L)).addSelect(user.account().upper()).asBaseTable();
        var upsert = sql.createUpsert(user, source).key(user.id(), source.get_1())
                .merge(user.account(), source.get_2()).execute();
        var accounts = db.sql("select account from sys_user where id > 10 order by id")
                .mapValue(String.class).all().collectList();
        assertEquals(List.of("existing"), await(accounts));

        var rollback = new IllegalStateException("rollback");
        var failing = upsert.doOnNext(count -> assertEquals(2, count)).then(Mono.error(rollback));
        assertSame(rollback, assertThrows(IllegalStateException.class, () -> await(tx.transactional(failing))));
        assertEquals(List.of("existing"), await(accounts));
        await(db.sql("update sys_user set account = 'changed' where id = 1").then());
        assertEquals(2, await(tx.transactional(upsert)));
        assertEquals(List.of("CHANGED", "B"), await(accounts));
    }

    @Test
    void insertCountsAndReturningIgnoreOnlyConflictingRows() {
        var sql = client(factory, true);
        var count = copies(sql).execute();
        var returning = copies(sql).returning(user.id(), user.account(), user.description()).execute();
        assertEquals(3L, await(db.sql("select count(*) from sys_user").mapValue(Long.class).one()));
        assertEquals(List.of(new Tuple3<>(12L, "b-copy", null)), await(tx.transactional(returning)));
        assertEquals(List.of(), await(tx.transactional(returning)));
        assertEquals(0, await(tx.transactional(count)));
        await(db.sql("delete from sys_user where id = 12").then());
        assertEquals(1, await(tx.transactional(count)));
    }

    @Test
    void mapperRunsOnlyForReturnedRows() {
        var sql = client(factory, true);
        var mapped = copies(sql).returning(new TupleMapper<String>() {
            @Override
            public List<Selection<?>> getSelections() {
                return List.of(user.id(), user.account());
            }

            @Override
            public String createTuple(Object[] args) {
                return args[0] + "/" + args[1];
            }
        }).execute();
        assertEquals(List.of("12/b-copy"), await(tx.transactional(mapped)));
        assertEquals(List.of(), await(tx.transactional(mapped)));
    }
}
