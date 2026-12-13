package io.github.flynndi.jimmer.reactive.spring;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.r2dbc.spi.Parameter;
import io.r2dbc.spi.Parameters;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionStage;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

class ParameterBindingTest {

    private final BindingConnection connection = new BindingConnection();

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void executorCanPreserveNullTypesBeforeDefaultUnwrapping(boolean preserveTypes) {
        var client = ReactiveJSqlClient.newBuilder().setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(SysUser.class))
                .setConnectionManager(ReactiveConnectionManager.of(() -> completedFuture(connection), c -> completedFuture(null)))
                .setExecutor(preserveTypes ? new TypedExecutor() : ReactiveExecutor.DEFAULT).build();
        var user = SysUserTable.$;
        var type = Expression.string().sql("pg_typeof(%v)::text", ctx -> ctx.value(new DbLiteral.DbNull(Long.class)));
        client.createQuery(user).select(type).execute().toCompletableFuture().resultNow();

        // set(path, (String) null) renders literal SQL NULL. Use a bound expression here.
        var description = Expression.string().sql("%v", ctx -> ctx.value(new DbLiteral.DbNull(String.class)));
        client.createUpdate(user).set(user.description(), description).execute().toCompletableFuture().resultNow();
        var a = SysUserDraft.$.produce(d -> d.setDescription(null));
        var b = SysUserDraft.$.produce(d -> d.setDescription("kept"));
        client.saveEntities(List.of(a, b), INSERT_ONLY, APPEND).toCompletableFuture().resultNow();

        assertBinding(connection.query, preserveTypes ? Long.class : null);
        assertBinding(connection.updates.getFirst(), preserveTypes ? String.class : null);
        assertBinding(connection.batch.getFirst(), preserveTypes ? String.class : null);
        assertEquals(List.of("kept"), connection.batch.getLast());
    }

    private static void assertBinding(List<Object> args, Class<?> type) {
        if (type == null) {
            assertNull(args.getFirst());
        } else {
            var parameter = assertInstanceOf(Parameter.class, args.getFirst());
            assertSame(type, parameter.getType().getJavaType());
            assertNull(parameter.getValue());
        }
    }

    @Test
    void cacheInvalidationsWriteBareNullsDirectlyToTheConnection() {
        var cache = new ReactiveTransactionCacheOperator(null, 1, () -> completedFuture(null));
        var type = ImmutableType.get(SysUser.class);
        cache.deleteAll(connection, type, List.of(1L), null).toCompletableFuture().resultNow();
        assertNull(connection.updates.getFirst().get(2)); // property_name
        assertNull(connection.updates.getFirst().get(4)); // reason
        cache.recordChanges(connection, () -> false, changes -> {
            changes.accept(type.getIdProp(), 1L);
            return completedFuture(1);
        }).toCompletableFuture().resultNow();
        assertNull(connection.updates.get(1).get(2)); // property_name in the marker replacement
    }

    private static final class TypedExecutor implements ReactiveExecutor {
        private List<Object> bind(List<Object> args) {
            return args.stream().map(arg -> arg instanceof DbLiteral.DbNull n ? Parameters.in(n.getType()) : arg).toList();
        }

        @Override
        public CompletionStage<ReactiveResultSet> select(ReactiveConnection c, String sql, List<Object> args) {
            return DEFAULT.select(c, sql, bind(args));
        }

        @Override
        public CompletionStage<Integer> update(ReactiveConnection c, String sql, List<Object> args) {
            return DEFAULT.update(c, sql, bind(args));
        }

        @Override
        public CompletionStage<List<ReactiveResultSet>> selectBatch(ReactiveConnection c, String sql, List<List<Object>> rows) {
            return DEFAULT.selectBatch(c, sql, rows.stream().map(this::bind).toList());
        }
    }

    private static final class BindingConnection implements ReactiveConnection {
        List<Object> query;
        List<List<Object>> batch;
        final List<List<Object>> updates = new ArrayList<>();

        @Override
        public boolean isTransactionActive() { return true; }

        @Override
        public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
            query = args;
            return completedFuture(new ReactiveResultSet(sql.contains("pg_current_xact_id()") ?
                    List.of(i -> i == 0 ? 7L : "42") : List.of()));
        }

        @Override
        public CompletionStage<Integer> update(String sql, List<Object> args) {
            updates.add(args);
            return completedFuture(1);
        }

        @Override
        public CompletionStage<List<ReactiveResultSet>> selectBatch(String sql, List<List<Object>> rows) {
            batch = rows;
            return completedFuture(List.of(new ReactiveResultSet(List.of(i -> 1L)), new ReactiveResultSet(List.of(i -> 2L))));
        }
    }
}
