package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;

class PostgresQueryConfigTest extends PostgresConfigTestSupport {

    @Test
    void usesArrayMembershipAndOptimizesOnlyEligiblePages() {
        await(db.sql("insert into sys_user(id, account) select i, 'u' || i from generate_series(1, 8) i").then());
        try (var context = application(new Class<?>[] { SysUser.class },
                "in-list-padding-enabled", "true",
                "offset-optimizing-threshold", "4", "reverse-sort-optimization-enabled", "true")) {
            var client = context.getBean(ReactorJSqlClient.class);
            var u = SysUserTable.$;
            var ids = List.of(1L, 2L, 3L);
            assertEquals(ids, await(client.createQuery(u).where(u.id().in(ids)).orderBy(u.id()).select(u.id()).execute()));
            assertTrue(statements.getLast().contains("= any($1)"), statements::toString);

            var users = client.createQuery(u).orderBy(u.id()).select(u.fetch(SysUserFetcher.$.account()));
            assertEquals(4L, await(users.limit(1, 3).fetchOne()).id());
            assertFalse(statements.getLast().contains("optimize_core_id_"), statements::toString);
            assertEquals(5L, await(users.limit(1, 4).fetchOne()).id());
            assertTrue(statements.getLast().contains("optimize_core_id_"), statements::toString);

            var query = client.createQuery(u).orderBy(u.id()).select(u.id());
            var tail = await(query.fetchPage(2, 3));
            assertEquals(List.of(7L, 8L), tail.getRows());
            assertTrue(statements.getLast().contains(" desc limit "), statements::toString);
            assertEquals(tail, await(query.setReverseSortOptimizationEnabled(false).fetchPage(2, 3)));
            assertTrue(statements.getLast().contains(" asc limit "), statements::toString);
        }
    }
}
