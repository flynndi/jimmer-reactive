package io.github.flynndi.jimmer.reactive.r2dbc.mysql;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcTestSupport;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.r2dbc.spi.R2dbcException;
import reactor.core.publisher.Mono;

class MySqlBatchSaveTest extends R2dbcTestSupport {

    MySqlBatchSaveTest() {
        super(NativeDatabases.MYSQL, new MySqlDialect());
    }

    @BeforeEach
    void createUsers() throws Exception {
        await(db.update("create temporary table SYS_USER(ID bigint auto_increment primary key, " +
                "ACCOUNT varchar(32) unique, EMAIL varchar(32) unique, DESCRIPTION varchar(32)) auto_increment=41", List.of()));
    }

    @Test
    void keepsInputOrderAcrossShapesAndReadsEachGeneratedKey() throws Exception {
        var client = clientBuilder(SysUser.class).build();
        assertTrue(await(client.saveEntities(List.of(), INSERT_ONLY, APPEND)).getItems().isEmpty());
        var users = List.of(SysUserDraft.$.produce(d -> d.setAccount("A")),
                SysUserDraft.$.produce(d -> d.setId(101L).setAccount("B").setDescription(null)),
                SysUserDraft.$.produce(d -> d.setAccount("C")));
        var result = await(client.saveEntities(users, INSERT_ONLY, APPEND));
        assertEquals(3, result.getAffectedRowCount(SysUser.class));
        assertEquals(List.of(41L, 101L, 102L), result.getItems().stream().map(i -> i.getModifiedEntity().id()).toList());
        var rows = await(db.select("select ID from SYS_USER order by ACCOUNT", List.of())).rows();
        for (int i = 0; i < users.size(); i++) {
            assertSame(users.get(i), result.getItems().get(i).getOriginalEntity());
            assertEquals(rows.get(i).get(0), result.getItems().get(i).getModifiedEntity().id());
        }
    }

    @Test
    void aSecondUniqueKeyCannotRedirectTheSaveToAnotherAccount() throws Exception {
        var client = clientBuilder(SysUser.class).build();
        await(Mono.from(connection.beginTransaction()).toFuture());
        try {
            var a = SysUserDraft.$.produce(d -> d.setAccount("A").setEmail("a@example.org"));
            var b = SysUserDraft.$.produce(d -> d.setAccount("B").setEmail("b@example.org"));
            await(client.saveEntities(List.of(a, b), INSERT_ONLY, APPEND));
            var conflict = SysUserDraft.$.produce(a, d -> d.setEmail(b.email()).setDescription("changed"));
            var failure = assertThrows(ExecutionException.class, () -> await(client.save(conflict)));
            assertEquals(1062, assertInstanceOf(R2dbcException.class, failure.getCause()).getErrorCode());
            var rows = await(db.select("select ACCOUNT, EMAIL, DESCRIPTION from SYS_USER order by ID", List.of())).rows();
            assertEquals(List.of("A", "B"), rows.stream().map(r -> r.get(0)).toList());
            assertEquals(List.of(a.email(), b.email()), rows.stream().map(r -> r.get(1)).toList());
            assertTrue(rows.stream().allMatch(r -> r.get(2) == null));
        } finally {
            await(Mono.from(connection.rollbackTransaction()).toFuture());
        }
    }

    @Test
    void skipsLaterRowsWhenTheMiddleInsertFails() throws Exception {
        var client = clientBuilder(SysUser.class).build();
        var duplicate = SysUserDraft.$.produce(d -> d.setAccount("A"));
        var later = SysUserDraft.$.produce(d -> d.setAccount("B"));
        var error = assertThrows(ExecutionException.class,
                () -> await(client.saveEntities(List.of(duplicate, duplicate, later), INSERT_ONLY, APPEND)));
        assertInstanceOf(R2dbcException.class, error.getCause());
        assertEquals(1, await(db.select("select ID from SYS_USER", List.of())).rows().size());
    }
}
