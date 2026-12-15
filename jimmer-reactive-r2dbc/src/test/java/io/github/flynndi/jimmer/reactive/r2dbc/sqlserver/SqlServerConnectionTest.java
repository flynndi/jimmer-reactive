package io.github.flynndi.jimmer.reactive.r2dbc.sqlserver;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.dialect.SqlServerDialect;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcDriver;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcTestSupport;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.r2dbc.spi.R2dbcException;
import reactor.core.publisher.Mono;

class SqlServerConnectionTest extends R2dbcTestSupport {

    private final List<String> statements = new ArrayList<>();

    SqlServerConnectionTest() {
        super(NativeDatabases.SQL_SERVER, new SqlServerDialect());
    }

    @Test
    void bindsRepeatedUnicodeValuesTypedNullAndTemporalValuesByName() throws Exception {
        assertEquals("Microsoft SQL Server", factory.getMetadata().getName());
        assertEquals(R2dbcDriver.SQL_SERVER, R2dbcDriver.from(factory));
        assertEquals(R2dbcDriver.SQL_SERVER, connectionDriver());
        assertThrows(ClassNotFoundException.class, () -> Class.forName("io.r2dbc.postgresql.PostgresqlConnectionFactory"));
        var sql = db.renderSql("select ?, ?, ?, ?, ?", List.of(8, 11, 14, 17, 20), 5);
        assertEquals("select @P0, @P1, @P2, @P3, @P4", sql);
        var text = "杭州 · Jimmer";
        var time = LocalDateTime.of(2026, 12, 14, 13, 45, 23, 123456700);
        var rows = await(R2dbcReactiveExecutor.INSTANCE.select(db, sql,
                List.of(text, text, new DbLiteral.DbNull(String.class), time.toLocalDate(), time))).rows();
        assertEquals(1, rows.size());
        var row = rows.getFirst();
        assertEquals(text, row.get(0));
        assertEquals(text, row.get(1));
        assertNull(row.get(2));
        assertEquals(time.toLocalDate(), row.get(3));
        assertEquals(time, row.get(4));
    }

    @Test
    void consumesRowsAroundUpdateCountsAndDrainsAllCounts() throws Exception {
        await(db.update("create table #counts (id int)", List.of()));
        var rows = await(db.select("select 1; insert into #counts values (2), (3); select max(id) from #counts",
                List.of())).rows();
        assertEquals(List.of(1, 3), rows.stream().map(row -> row.get(0)).toList());
        assertEquals(3, await(db.update("update #counts set id = id + 1; delete from #counts where id = 4", List.of())));
        assertEquals(3, await(db.select("select id from #counts", List.of())).rows().getFirst().get(0));
    }

    @Test
    void consumesOneOutputProjectionThenUpdatesAndDeletesByAlias() throws Exception {
        var client = users();
        var input = SysUserDraft.$.produce(d -> d.setAccount("张三"));
        var fields = SysUserFetcher.$.account().description();
        var saved = await(client.saveCommand(input).setMode(INSERT_ONLY).setSaveReturningEnabled().execute(fields));
        assertEquals(1, saved.getAffectedRowCount(SysUser.class));
        var user = saved.getModifiedEntity();
        assertEquals(41L, user.id());
        assertEquals("generated", user.description());
        assertEquals(1, statements.size(), statements::toString);
        assertTrue(statements.getFirst().contains("output inserted.id"), statements::toString);
        assertFalse(db.supportsGeneratedKeys());
        var t = SysUserTable.$;
        assertEquals(1, await(client.createUpdate(t).set(t.description(), "changed").where(t.id().eq(user.id())).execute()));
        var updated = await(client.findById(fields, user.id()));
        assertEquals(input.account(), updated.account());
        assertEquals("changed", updated.description());
        assertEquals(1, await(client.createDelete(t).where(t.id().eq(user.id())).execute()));
        assertNull(await(client.findById(fields, user.id())));
    }

    @Test
    void enabledInsertTriggerRejectsOutputWithoutRetry() throws Exception {
        var client = users();
        await(db.update("create trigger jr_after_insert on SYS_USER after insert as begin set nocount on; end", List.of()));
        var input = SysUserDraft.$.produce(d -> d.setAccount("trigger"));
        var failure = assertThrows(ExecutionException.class, () -> await(client.save(input, INSERT_ONLY, APPEND)));
        assertEquals(334, assertInstanceOf(R2dbcException.class, failure.getCause()).getErrorCode());
        assertEquals(1, statements.size(), statements::toString);
        assertTrue(await(db.select("select ID from SYS_USER", List.of())).rows().isEmpty());
    }

    private ReactiveJSqlClient users() throws Exception {
        // SQL Server disallows triggers on temporary tables. Roll back the DDL with the test data.
        await(Mono.from(connection.beginTransaction()).toFuture());
        await(db.update("create table SYS_USER (ID bigint identity(41,1) primary key, " +
                "ACCOUNT nvarchar(32) not null, DESCRIPTION nvarchar(32) default N'generated')", List.of()));
        return recordingClient(sql -> statements.add(sql.toLowerCase(Locale.ROOT)), SysUser.class);
    }

    @AfterEach
    void rollback() throws Exception {
        if (db != null && db.isTransactionActive())
            await(Mono.from(connection.rollbackTransaction()).toFuture());
    }
}
