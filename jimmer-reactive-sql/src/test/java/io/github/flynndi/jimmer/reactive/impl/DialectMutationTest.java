package io.github.flynndi.jimmer.reactive.impl;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.dialect.SqlServerDialect;
import org.babyfish.jimmer.sql.model.ld.BoolKeyFile;
import org.babyfish.jimmer.sql.model.ld.BoolKeyFileTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;

class DialectMutationTest implements ReactiveConnection {

    private String statement;
    private List<Object> bindings;

    @Test
    void sqlServerTargetsTheAliasForBothKindsOfUpdateAndDelete() {
        var client = ReactiveJSqlClient.newBuilder().setDialect(new SqlServerDialect())
                .setEntityManager(new EntityManager(BoolKeyFile.class))
                .setConnectionManager(ReactiveConnectionManager.of(() -> completedFuture(this), c -> completedFuture(null)))
                .build();
        var file = BoolKeyFileTable.$;
        assertEquals(1, client.createUpdate(file).set(file.name(), "new").where(file.id().eq(7L))
                .execute().toCompletableFuture().join());
        assertTrue(statement.startsWith("update tb_1_ set NAME = ? from BOOL_KEY_FILE tb_1_ where "), statement);
        assertTrue(statement.contains("tb_1_.DELETED <> ?"), statement);
        assertEquals(List.of("new", 7L, true), bindings);
        assertEquals(1, client.createDelete(file).where(file.id().eq(7L)).execute().toCompletableFuture().join());
        assertTrue(statement.startsWith("update tb_1_ set DELETED = ? from BOOL_KEY_FILE tb_1_ where "), statement);
        assertTrue(statement.contains("tb_1_.DELETED <> ?"), statement);
        assertEquals(List.of(true, 7L, true), bindings);
        client.deleteById(BoolKeyFile.class, 7L, DeleteMode.PHYSICAL).toCompletableFuture().join();
        assertEquals("delete tb_1_ from BOOL_KEY_FILE tb_1_ where tb_1_.ID = ?", statement);
        assertEquals(List.of(7L), bindings);
    }

    @Override
    public CompletionStage<Integer> update(String sql, List<Object> args) {
        statement = sql;
        bindings = args;
        return completedFuture(1);
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
        return fail(sql);
    }

    @Override
    public boolean isTransactionActive() {
        return false;
    }
}
