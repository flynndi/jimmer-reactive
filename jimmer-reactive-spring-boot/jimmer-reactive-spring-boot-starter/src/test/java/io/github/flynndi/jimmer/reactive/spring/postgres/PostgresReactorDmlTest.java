package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import reactor.core.publisher.Mono;

class PostgresReactorDmlTest extends PostgresTestSupport {

    private final SysUserTable user = SysUserTable.$;

    @BeforeEach
    void seedUsers() {
        await(db.sql("insert into sys_user(id, account, description) values (1,'a','old'),(2,'b','old')").then());
    }

    @Test
    void prebuiltUpdateReevaluatesAssignmentsButConfiguresPredicatesOnlyOnce() {
        var sql = client(factory, true);
        var calls = new AtomicInteger();
        var command = sql.createUpdate(user);
        assertSame(user, command.getTable());
        var update = command.set(user.description(), user.description().concat("!"))
                .set(user.area(), "new")
                .whereIf(true, () -> {
                    calls.incrementAndGet();
                    return user.id().eq(1L);
                }).execute();
        var values = db.sql("select concat(description, area) from sys_user order by id")
                .mapValue(String.class).all().collectList();
        assertEquals(List.of("old", "old"), await(values));
        assertThrows(IllegalStateException.class, () -> await(update));
        assertEquals(1, await(tx.transactional(update)));
        assertEquals(1, await(tx.transactional(update)));
        assertEquals(List.of("old!!new", "old"), await(values));
        assertEquals(1, calls.get());
    }

    @Test
    void conditionalDeleteUsesTheSubscribersTransactionAndReportsEachCount() {
        var sql = client(factory, true);
        var delete = sql.createDelete(user).setMode(DeleteMode.PHYSICAL)
                .where(user.account().eq("a")).whereIf(false, () -> fail("Unused predicate")).execute();
        var ids = db.sql("select id from sys_user order by id").mapValue(Long.class).all().collectList();
        assertEquals(List.of(1L, 2L), await(ids));

        var rollback = new IllegalStateException("rollback");
        var failing = delete.doOnNext(count -> assertEquals(1, count)).then(Mono.error(rollback));
        assertSame(rollback, assertThrows(IllegalStateException.class, () -> await(tx.transactional(failing))));
        assertEquals(List.of(1L, 2L), await(ids));
        assertEquals(1, await(tx.transactional(delete)));
        assertEquals(0, await(tx.transactional(delete)));
        assertEquals(List.of(2L), await(ids));
    }
}
