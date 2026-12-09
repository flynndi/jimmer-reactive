// Jimmer Reactive: Cover lock rendering with an in-memory SQL context.
package org.babyfish.jimmer.sql.dialect;

import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.ast.impl.query.ForUpdate;
import org.babyfish.jimmer.sql.ast.impl.render.BatchSqlBuilder;
import org.babyfish.jimmer.sql.ast.query.LockMode;
import org.babyfish.jimmer.sql.ast.query.LockWait;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class MariaDbDialectTest {

    @Test
    public void testLockSyntax() {
        MariaDbDialect baseline = new MariaDbDialect();
        assertEquals(" for update", render(baseline, LockMode.UPDATE, LockWait.DEFAULT));
        assertEquals(" lock in share mode", render(baseline, LockMode.SHARE, LockWait.DEFAULT));
        assertThrows(IllegalArgumentException.class, () -> render(baseline, LockMode.UPDATE, LockWait.NO_WAIT));
        assertThrows(IllegalArgumentException.class, () -> render(baseline, LockMode.PG_KEY_SHARE, LockWait.DEFAULT));

        MariaDbDialect old = new MariaDbDialect(10, 2);
        assertThrows(IllegalArgumentException.class, () -> render(old, LockMode.UPDATE, LockWait.seconds(1)));
        MariaDbDialect withTimeout = new MariaDbDialect(10, 3);
        assertEquals(" for update nowait", render(withTimeout, LockMode.UPDATE, LockWait.NO_WAIT));
        assertEquals(" lock in share mode wait 2", render(withTimeout, LockMode.SHARE, LockWait.seconds(2)));
        assertThrows(IllegalArgumentException.class, () -> render(withTimeout, LockMode.UPDATE, LockWait.SKIP_LOCKED));
        assertEquals(" for update skip locked", render(new MariaDbDialect(10, 6), LockMode.UPDATE, LockWait.SKIP_LOCKED));
        assertEquals(" for update skip locked", render(new MariaDbDialect(11, 0), LockMode.UPDATE, LockWait.SKIP_LOCKED));
    }

    private String render(MariaDbDialect dialect, LockMode mode, LockWait wait) {
        BatchSqlBuilder builder = new BatchSqlBuilder(SqlTestClients.forPlanning(dialect, null));
        dialect.renderForUpdate(builder, new ForUpdate(mode, wait));
        return builder.build().get_1();
    }

}
