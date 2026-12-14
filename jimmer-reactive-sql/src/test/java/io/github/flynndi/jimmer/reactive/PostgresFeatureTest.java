package io.github.flynndi.jimmer.reactive;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.runtime.PostgresDatabaseValidator;

class PostgresFeatureTest {

    private final ReactiveConnection other = new StubConnection() {
        @Override
        public String databaseProductName() {
            return "MySQL";
        }

        @Override
        public boolean isTransactionActive() {
            return true;
        }

        @Override
        public CompletionStage<Integer> update(String sql, List<Object> args) {
            return fail("Unexpected SQL: " + sql);
        }
    };

    private final ReactiveTransactionCacheOperator operator = new ReactiveTransactionCacheOperator(
            null, 1, () -> fail("Unexpected invalidation"));

    private final ReactiveJSqlClient.Builder builder = ReactiveJSqlClient.newBuilder()
            .setEntityManager(new EntityManager(SysUser.class))
            .setConnectionManager(ReactiveConnectionManager.of(() -> fail("Unexpected borrow"), c -> completedFuture(null)));

    @Test
    void validationChecksTheConfiguredDialectAndTheActualConnectionBeforeCatalogAccess() {
        var mysql = builder.setDialect(new MySqlDialect()).build();
        unsupported(PostgresDatabaseValidator.validate(mysql, other), "MySqlDialect");
        var pg = builder.setDialect(new PostgresDialect()).build();
        unsupported(PostgresDatabaseValidator.validate(pg, other), "MySQL");
        unsupported(PostgresDatabaseValidator.validate(pg, new StubConnection()), "unknown database");
    }

    @Test
    void cacheChecksTheFinalDialectAfterCustomization() {
        builder.setTransactionCacheOperator(operator).setDialect(new PostgresDialect())
                .addCustomizers(b -> b.setDialect(new MySqlDialect()));
        var failure = assertThrows(IllegalStateException.class, builder::build);
        assertTrue(failure.getMessage().contains("MySqlDialect"));
    }

    @Test
    void unknownProductCannotStartCacheInitialization() {
        var connection = new StubConnection() {
            @Override
            public boolean isTransactionActive() {
                return true;
            }
        };
        unsupported(operator.initialize(connection), "unknown database");
    }

    @Test
    void directCacheOperationsRejectAnotherDatabaseEvenInsideATransaction() {
        var type = ImmutableType.get(SysUser.class);
        unsupported(operator.initialize(other), "MySQL");
        unsupported(operator.recordAll(other), "MySQL");
        unsupported(operator.recordChanges(other, () -> false, changes -> fail("Unexpected work")), "MySQL");
        unsupported(operator.deleteAll(other, type, List.of(1L), null), "MySQL");
        unsupported(operator.deleteAll(other, type.getIdProp(), List.of(1L), null), "MySQL");
        unsupported(operator.flush(other), "MySQL");
    }

    private static void unsupported(CompletionStage<?> stage, String expected) {
        var failure = assertInstanceOf(UnsupportedOperationException.class, stage.toCompletableFuture().exceptionNow());
        assertTrue(failure.getMessage().contains(expected), failure::getMessage);
    }
}
