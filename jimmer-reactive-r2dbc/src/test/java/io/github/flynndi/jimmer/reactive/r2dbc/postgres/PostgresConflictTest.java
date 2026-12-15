package io.github.flynndi.jimmer.reactive.r2dbc.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.babyfish.jimmer.sql.model.SysUserProps;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;
import io.r2dbc.spi.R2dbcDataIntegrityViolationException;
import reactor.core.publisher.Mono;

class PostgresConflictTest extends PostgresTestSupport {

    private ReactiveJSqlClient client;

    @BeforeEach
    void prepareUsers() throws Exception {
        client = clientBuilder(SysUser.class).build();
        await(db.update("""
                create temporary table sys_user(
                    id bigint generated always as identity primary key,
                    account text constraint login_unique unique check (account <> '')
                )
                """, List.of()));
        await(db.update("insert into pg_temp.sys_user(account) values ('taken')", List.of()));
    }

    private Throwable failedInsert(String account, boolean translate) {
        var user = SysUserDraft.$.produce(draft -> draft.setAccount(account));
        return assertThrows(ExecutionException.class, () -> await(client.saveCommand(user)
                .setMode(SaveMode.INSERT_ONLY).setConstraintViolationTranslatable(translate).execute())).getCause();
    }

    @Test
    void preservesStructuredDiagnosticsOutsideATransaction() {
        var error = assertInstanceOf(UniqueConstraintViolation.class, failedInsert("taken", true));
        assertEquals("23505", error.getSqlState());
        assertEquals("login_unique", error.getConstraint());
        assertEquals("sys_user", error.getTable());
        assertTrue(error.getSchema().startsWith("pg_temp_"));
        assertInstanceOf(R2dbcDataIntegrityViolationException.class, error.getCause());
        assertFalse(db.isTransactionActive());
    }

    @Test
    void preservesDriverErrorsWhenDisabledOrNotUniqueViolations() {
        var raw = assertInstanceOf(R2dbcDataIntegrityViolationException.class, failedInsert("taken", false));
        assertEquals("23505", raw.getSqlState());
        var check = assertInstanceOf(R2dbcDataIntegrityViolationException.class, failedInsert("", true));
        assertEquals("23514", check.getSqlState());
    }

    @Test
    void recoversBeforeInvestigatingAndLeavesRollbackToTheOwner() throws Exception {
        await(Mono.from(connection.beginTransaction()).toFuture());
        var user = SysUserDraft.$.produce(draft -> draft.setAccount("outer"));
        var fetcher = SysUserFetcher.$.account();
        long id;
        try {
            id = await(client.saveCommand(user).setMode(SaveMode.INSERT_ONLY).execute()).getModifiedEntity().id();
            var error = assertInstanceOf(SaveException.NotUnique.class, failedInsert("outer", true));
            assertTrue(error.isMatched(SysUserProps.ACCOUNT));
            assertEquals("outer", error.getValue(SysUserProps.ACCOUNT));
            assertEquals("login_unique", assertInstanceOf(UniqueConstraintViolation.class, error.getCause()).getConstraint());
            assertEquals("outer", await(client.findById(fetcher, id)).account());
        } finally {
            await(Mono.from(connection.rollbackTransaction()).toFuture());
        }
        assertNull(await(client.findById(fetcher, id)));
    }
}
