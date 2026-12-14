package io.github.flynndi.jimmer.reactive.runtime;

import static io.github.flynndi.jimmer.reactive.runtime.ReactiveSqlClientConfig.resolveDialect;
import static org.junit.jupiter.api.Assertions.*;

import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.junit.jupiter.api.Test;

class ReactiveSqlClientConfigTest {

    private static final ClassLoader LOADER = ReactiveSqlClientConfigTest.class.getClassLoader();

    public static class CustomDialect extends PostgresDialect {
    }

    @Test
    void onlyTheStandardPostgresClassSelectsTheDriverAdapter() throws ReflectiveOperationException {
        var adapter = new PostgresDialect();
        assertSame(adapter, resolveDialect(PostgresDialect.class.getName(), LOADER,
                () -> fail("unexpected bean lookup"), () -> adapter, MySqlDialect::new));
        assertInstanceOf(CustomDialect.class, resolveDialect(CustomDialect.class.getName(), LOADER,
                () -> fail("unexpected bean lookup"), () -> fail("unexpected adapter"), MySqlDialect::new));
    }

    @Test
    void prefersTheApplicationBeanOverInference() throws ReflectiveOperationException {
        var bean = new CustomDialect();
        assertSame(bean, resolveDialect(" ", LOADER, () -> bean,
                () -> fail("unexpected adapter"), () -> fail("unexpected inference")));
    }

    @Test
    void propagatesAmbiguousBeanLookup() {
        var failure = new IllegalStateException("ambiguous dialects");
        assertSame(failure, assertThrows(IllegalStateException.class, () -> resolveDialect(null, LOADER, () -> {
            throw failure;
        }, PostgresDialect::new, MySqlDialect::new)));
    }

    @Test
    void infersOnlyWhenUnconfiguredAndPreservesThePostgresDefault() throws ReflectiveOperationException {
        assertInstanceOf(MySqlDialect.class, resolveDialect(null, LOADER, () -> null,
                () -> fail("unexpected adapter"), MySqlDialect::new));
        var adapter = new PostgresDialect();
        assertSame(adapter, resolveDialect(null, LOADER, () -> null, () -> adapter));
    }
}
