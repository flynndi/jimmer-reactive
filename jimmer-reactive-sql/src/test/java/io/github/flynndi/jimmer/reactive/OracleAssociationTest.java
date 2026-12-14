package io.github.flynndi.jimmer.reactive;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.dialect.OracleDialect;
import org.babyfish.jimmer.sql.model.filter.File;
import org.babyfish.jimmer.sql.model.filter.FileProps;
import org.babyfish.jimmer.sql.model.filter.User;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class OracleAssociationTest extends StubConnection {

    private final List<List<Object>> bindings = new ArrayList<>();
    private CompletableFuture<Integer> pending;
    private int acquired;
    private int released;

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void insertsOneLinkAtATimeOnTheSameConnection(boolean failSecond) {
        var client = ReactiveJSqlClient.newBuilder().setDialect(new OracleDialect())
                .setEntityManager(new EntityManager(File.class, User.class))
                .setConnectionManager(ReactiveConnectionManager.of(() -> {
                    acquired++;
                    return completedFuture(this);
                }, connection -> {
                    assertSame(this, connection);
                    released++;
                    return completedFuture(null);
                })).build();
        var result = client.getAssociations(FileProps.USERS)
                .insertAll(List.of(1L), List.of(7L, 8L, 9L)).toCompletableFuture();
        assertEquals(List.of(List.of(1L, 7L)), bindings);
        assertTrue(pending.complete(1));
        assertEquals(List.of(List.of(1L, 7L), List.of(1L, 8L)), bindings);
        assertEquals(0, released);
        if (failSecond) {
            var failure = new IllegalStateException("second insert");
            assertTrue(pending.completeExceptionally(failure));
            assertSame(failure, result.exceptionNow());
            assertEquals(2, bindings.size());
        } else {
            assertTrue(pending.complete(1));
            assertEquals(List.of(1L, 9L), bindings.getLast());
            assertTrue(pending.complete(1));
            assertEquals(3, result.resultNow());
        }
        assertEquals(1, acquired);
        assertEquals(1, released);
    }

    @Override
    public CompletionStage<Integer> update(String sql, List<Object> args) {
        assertEquals("insert into FILE_USER_MAPPING(FILE_ID, USER_ID) values(?, ?)", sql.replace(" (", "("));
        bindings.add(args);
        pending = new CompletableFuture<>();
        return pending;
    }
}
