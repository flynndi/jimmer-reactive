package io.github.flynndi.jimmer.reactive.spring;

import static io.github.flynndi.jimmer.reactive.spring.SpringClientTestSupport.application;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;

import org.babyfish.jimmer.sql.runtime.DatabaseValidationMode;
import org.junit.jupiter.api.Test;
import org.springframework.beans.BeansException;
import org.springframework.core.NestedExceptionUtils;

import io.github.flynndi.jimmer.reactive.spring.autoconfigure.JimmerReactiveProperties;

class JimmerReactivePropertiesTest {

    @Test
    void bindsLanguageAndCacheSettingsWithoutBorrowingAConnection() {
        try (var ctx = application(c -> {
        })) {
            var p = ctx.getBean(JimmerReactiveProperties.class);
            assertTrue(p.enabled());
            assertEquals(JimmerReactiveProperties.Language.JAVA, p.language());
            assertEquals(DatabaseValidationMode.NONE, p.databaseValidationMode());
            assertEquals(List.of(), p.executorContextPrefixes());
            assertFalse(p.transactionCache().enabled());
            assertEquals(32, p.transactionCache().batchSize());
            assertEquals(Duration.ofSeconds(1), p.transactionCache().flushInterval());
        }
        try (var ctx = application(c -> {
        }, "language", "JaVa", "database-validation-mode", "warning",
                "transaction-cache.batch-size", "9", "transaction-cache.flush-interval", "200ms")) {
            var p = ctx.getBean(JimmerReactiveProperties.class);
            assertEquals(JimmerReactiveProperties.Language.JAVA, p.language());
            assertEquals(DatabaseValidationMode.WARNING, p.databaseValidationMode());
            assertEquals(Duration.ofMillis(200), p.transactionCache().flushInterval());
            assertEquals(9, p.transactionCache().batchSize());
        }
    }

    @Test
    void rejectsMissingKotlinModuleAndUnknownLanguage() {
        var kotlin = assertThrows(BeansException.class, () -> application(c -> {
        }, "language", "KoTlIn"));
        assertTrue(NestedExceptionUtils.getMostSpecificCause(kotlin).getMessage().contains("jimmer-reactive-sql-kotlin"));
        var unknown = assertThrows(BeansException.class, () -> application(c -> {
        }, "language", "scala"));
        assertTrue(NestedExceptionUtils.getMostSpecificCause(unknown).getMessage().contains("scala"));
    }

    @Test
    void reportsInvalidOptionsByName() {
        invalid("default-reference-fetch-type", "auto");
        invalid("default-batch-size", "0");
        invalid("default-list-batch-size", "-1");
        invalid("max-join-fetch-depth", "-1");
        invalid("offset-optimizing-threshold", "-1");
        invalid("max-command-join-count", "9");
        invalid("transaction-cache.batch-size", "0");
        invalid("transaction-cache.flush-interval", "0s");
    }

    private void invalid(String name, String value) {
        var ex = assertThrows(BeansException.class,
                () -> application(c -> {
                }, "transaction-cache.enabled", "true", name, value));
        var message = NestedExceptionUtils.getMostSpecificCause(ex).getMessage();
        assertTrue(message.contains("jimmer.reactive." + name), message);
    }
}
