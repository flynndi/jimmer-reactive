package io.github.flynndi.jimmer.reactive.impl;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.exception.EmptyResultException;
import org.babyfish.jimmer.sql.model.hr.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;

class SaveResultVisibilityTest {

    @Test
    void saveFetchRetainsRootLogicalDeletionOnTheSuppliedConnection() {
        var calls = new AtomicInteger();
        var connection = new ReactiveConnection() {
            public boolean isTransactionActive() {
                return true;
            }

            public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
                assertTrue(sql.contains(".DELETED_MILLIS = ?"), sql);
                assertEquals(List.of(3L, 0L), args);
                calls.incrementAndGet();
                return CompletableFuture.completedFuture(new ReactiveResultSet(List.of()));
            }
        };
        var manager = ReactiveConnectionManager.of(() -> CompletableFuture.completedFuture(connection),
                ignored -> fail("Save result lookup must not borrow a second connection"));
        var client = new ReactiveJSqlClientBuilder().setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(Department.class, Employee.class)).setConnectionManager(manager).build();
        var execution = new QueryExecution(client, manager, ReactiveExecutor.DEFAULT, null);
        var query = new ReactiveEntitiesImpl(execution).forSaveCommandFetch(
                new StatementExecution(connection, ReactiveExecutor.DEFAULT, () -> false, null, null),
                DepartmentFetcher.$.name(), 3L);
        assertInstanceOf(EmptyResultException.class, query.toCompletableFuture().exceptionNow());
        assertEquals(1, calls.get());
    }
}
