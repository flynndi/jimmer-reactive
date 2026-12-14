package io.github.flynndi.jimmer.reactive.impl;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.UUID;

import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.model.BookStoreDraft;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.junit.jupiter.api.Test;

class ScalarUpsertTest {

    @Test
    void aVersionGuardAppliesToEveryAssignmentWithVersionLast() {
        var client = SqlTestClients.forPlanning(new MySqlDialect(), null);
        var input = BookStoreDraft.$.produce(d -> d.setId(UUID.randomUUID()).setName("new").setVersion(3));
        var plan = new ScalarSaveSql(client, (ImmutableSpi) input, ReactiveSaveOptions.defaults(client), List.of());
        // A MySQL affected-row count cannot prove that a version guard succeeded.
        assertFalse(plan.canUpsert());
        assertTrue(plan.needsTransaction());
        var sql = plan.upsert().sql();
        assertTrue(sql.contains("NAME = if(VERSION = values(VERSION), values(NAME), NAME)"), sql);
        assertTrue(sql.endsWith("VERSION = if(VERSION = values(VERSION), VERSION + 1, VERSION)"), sql);
        assertFalse(sql.contains("WEBSITE"), sql);
    }

    @Test
    void multipleUniqueKeysCannotSelectTheConflictTargetOnMySql() {
        var client = SqlTestClients.forPlanning(new MySqlDialect(), null);
        var input = SysUserDraft.$.produce(d -> d.setAccount("a").setEmail("e"));
        var plan = new ScalarSaveSql(client, (ImmutableSpi) input, ReactiveSaveOptions.defaults(client), List.of());
        assertFalse(plan.canUpsert());
        assertTrue(plan.lookup().sql().endsWith(" for update"));
    }
}
