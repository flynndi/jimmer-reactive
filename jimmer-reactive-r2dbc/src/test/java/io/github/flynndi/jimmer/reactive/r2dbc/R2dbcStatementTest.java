package io.github.flynndi.jimmer.reactive.r2dbc;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiFunction;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.dialect.SqlServerDialect;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.r2dbc.spi.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.context.Context;

class R2dbcStatementTest {

    private final List<Object> indices = new ArrayList<>();
    private final List<Object> values = new ArrayList<>();
    private final List<Result> results = new ArrayList<>();
    private int executions;
    private int consumed;
    private String column;
    private String keyName;
    private String statementSql;
    private boolean autoCommit = true;
    private int fetchSize;
    private Context context = Context.empty();
    private Mono<Boolean> validation = Mono.error(new AssertionError("Unexpected validation"));

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, handler));
    }

    private R2dbcReactiveConnection connection(R2dbcDriver driver) {
        Connection raw = proxy(Connection.class, (c, method, args) -> {
            if (method.getName().equals("isAutoCommit"))
                return autoCommit;
            if (method.getName().equals("validate")) {
                assertEquals(ValidationDepth.REMOTE, args[0]);
                return validation;
            }
            assertEquals("createStatement", method.getName());
            statementSql = (String) args[0];
            return statement(false);
        });
        return new R2dbcReactiveConnection(raw, driver);
    }

    private Statement statement(boolean streaming) {
        return proxy(Statement.class, (stmt, action, params) -> switch (action.getName()) {
            case "fetchSize" -> {
                fetchSize = (int) params[0];
                yield statement(true);
            }
            case "bind" -> {
                indices.add(params[0]);
                values.add(params[1]);
                yield stmt;
            }
            case "returnGeneratedValues" -> {
                var names = (String[]) params[0];
                assertEquals(1, names.length);
                column = names[0];
                // The SPI default does nothing, so a successful execute alone cannot prove a key was returned.
                yield InvocationHandler.invokeDefault(stmt, action, params);
            }
            case "execute" -> {
                executions++;
                assertEquals(fetchSize > 0, streaming, "Execute on the statement returned by fetchSize");
                yield Flux.deferContextual(ctx -> {
                    context = Context.of(ctx);
                    return Flux.fromIterable(results);
                });
            }
            default -> throw new AssertionError(action);
        });
    }

    @ParameterizedTest
    @EnumSource(R2dbcDriver.class)
    void leavesUnknownValuesForTheDriverInsteadOfStringifyingThem(R2dbcDriver driver) {
        var value = new Object();
        var db = connection(driver);
        var sql = db.renderSql("select ?", List.of(8), 1);
        R2dbcReactiveExecutor.INSTANCE.select(db, sql, List.of(value)).toCompletableFuture().join();
        assertSame(value, values.getFirst());
    }

    @ParameterizedTest
    @CsvSource({
            "PostgreSQL,$1,$2", "H2,$1,$2", "MySQL,?,?", "MariaDB,?,?",
            "Microsoft SQL Server,@P0,@P1", "Microsoft SQL Server 2022 (RTM) - Developer Edition (64-bit),@P0,@P1",
            "Oracle Database,:P0,:P1"
    })
    void markersMatchBindings(String product, String first, String second) {
        var db = connection(R2dbcDriver.forProduct(product));
        String sql = db.renderSql("select '?', ?, ?", List.of(13, 16), 2);
        assertEquals("select '?', " + first + ", " + second, sql);
        var executor = new R2dbcReactiveExecutor((c, text, args) -> {
            var parameter = assertInstanceOf(Parameter.class, args.getLast());
            assertEquals(Integer.class, parameter.getType().getJavaType());
            return ReactiveExecutor.DEFAULT.select(c, text, args);
        });
        executor.select(db, sql, List.of("x", new DbLiteral.DbNull(int.class))).toCompletableFuture().join();
        assertEquals(first.endsWith("P0") ? List.of("P0", "P1") : List.of(0, 1), indices);
        assertEquals("x", values.getFirst());
        assertNull(assertInstanceOf(Parameter.class, values.getLast()).getValue());
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 2 })
    void sqlServerUsesOneOutputStatementEvenForMissingOrAmbiguousIds(int rowCount) {
        var db = connection(R2dbcDriver.SQL_SERVER);
        var client = ReactiveJSqlClient.newBuilder().setDialect(new SqlServerDialect())
                .setEntityManager(new EntityManager(SysUser.class))
                .setExecutor(R2dbcReactiveExecutor.INSTANCE)
                .setConnectionManager(ReactiveConnectionManager.of(
                        () -> CompletableFuture.completedFuture(db), c -> CompletableFuture.completedFuture(null)))
                .build();
        results.add(result());
        for (int i = 0; i < rowCount; i++)
            results.add(result(41L + i, "generated"));
        results.add(result());
        var input = SysUserDraft.$.produce(d -> d.setAccount("first"));
        var stage = client.saveCommand(input).setMode(SaveMode.INSERT_ONLY).setSaveReturningEnabled()
                .execute(SysUserFetcher.$.description()).toCompletableFuture();
        if (rowCount == 1) {
            var saved = stage.join().getModifiedEntity();
            assertEquals(41L, saved.id());
            assertEquals("generated", saved.description());
        } else {
            assertInstanceOf(ExecutionException.class, stage.exceptionNow());
        }
        assertEquals("insert into SYS_USER(ACCOUNT) output inserted.ID, inserted.DESCRIPTION values(@P0)", statementSql);
        assertEquals(List.of("P0"), indices);
        assertNull(column, "OUTPUT already provides generated values");
        assertEquals(1, executions);
        assertEquals(results.size(), consumed);
    }

    @Test
    void batchRetainsDriverNeutralValuesAndRejectsUntypedNullBeforeExecution() {
        var db = connection(R2dbcDriver.ORACLE);
        var instant = Instant.EPOCH;
        var result = R2dbcReactiveExecutor.INSTANCE.selectBatch(db, "select :P0 from dual",
                List.of(List.of(instant), List.of(new DbLiteral.DbNull(Instant.class)))).toCompletableFuture().join();
        assertEquals(2, result.size());
        assertEquals(List.of("P0", "P0"), indices);
        assertSame(instant, values.getFirst());
        assertEquals(Instant.class, assertInstanceOf(Parameter.class, values.getLast()).getType().getJavaType());
        assertInstanceOf(IllegalArgumentException.class,
                db.update("update t set a = :P0", Collections.singletonList(null)).toCompletableFuture().exceptionNow());
        assertEquals(2, executions);
    }

    private Result result(Object... values) {
        return proxy(Result.class, (r, method, args) -> {
            assertEquals("map", method.getName());
            @SuppressWarnings("unchecked")
            var mapper = (BiFunction<Row, RowMetadata, ?>) args[0];
            return Mono.defer(() -> {
                consumed++;
                if (values.length == 0)
                    return Mono.empty();
                Row row = proxy(Row.class, (o, getter, index) -> {
                    assertEquals(1, index.length);
                    return values[(int) index[0]];
                });
                RowMetadata metadata = proxy(RowMetadata.class, (o, getter, ignored) -> {
                    assertEquals("getColumnMetadatas", getter.getName());
                    var column = proxy(ColumnMetadata.class, (c, getterName, unused) -> switch (getterName.getName()) {
                        case "getName" -> keyName;
                        case "getType" -> R2dbcType.BIGINT;
                        default -> fail(getterName.getName());
                    });
                    return Collections.nCopies(values.length, column);
                });
                var mapped = mapper.apply(row, metadata);
                Arrays.fill(values, null);
                return Mono.just(mapped);
            });
        });
    }

    @Test
    void streamUsesTheFetchedStatementTypedBindingsAndSubscriberContext() throws Exception {
        autoCommit = false;
        var db = connection(R2dbcDriver.POSTGRESQL).withContext(Context.of("tenant", "store"), raw -> true);
        var sink = new ManualSubscriber<ReactiveResultSet.Row>();
        byte[] bytes = { 1, 2, 3 };
        results.add(result(bytes));
        results.add(result());
        results.add(result(42L));
        String sql = db.renderSql("select ?, ?", List.of(8, 11), 2);
        var work = R2dbcReactiveExecutor.INSTANCE.stream(db, sql, List.of(7, new DbLiteral.DbNull(int.class)),
                8, sink).toCompletableFuture();
        assertNull(statementSql);
        sink.request(1);
        assertFalse(work.isDone());
        assertEquals("select $1, $2", statementSql);
        assertEquals(8, fetchSize);
        assertEquals("store", context.get("tenant"));
        assertEquals(List.of(0, 1), indices);
        var parameter = assertInstanceOf(Parameter.class, values.getLast());
        assertEquals(Integer.class, parameter.getType().getJavaType());
        assertNull(parameter.getValue());
        Arrays.fill(bytes, (byte) 0);
        var first = sink.awaitItems(1, Duration.ZERO).getFirst();
        assertArrayEquals(new byte[] { 1, 2, 3 }, (byte[]) first.get(0));
        sink.request(1);
        assertTrue(work.isDone());
        assertNull(work.resultNow());
        assertEquals(42L, sink.awaitItems(2, Duration.ZERO).getLast().get(0));
        assertEquals(1, executions);
        assertEquals(3, consumed);
        assertEquals(1, sink.terminals());
    }

    @Test
    void resultFailureWaitsForValidationAndRetainsTheOriginalException() throws Exception {
        autoCommit = false;
        var db = connection(R2dbcDriver.POSTGRESQL).withContext(Context.of("tenant", "store"), raw -> true);
        var sink = new ManualSubscriber<ReactiveResultSet.Row>();
        var error = new IllegalStateException("mapping");
        results.add(proxy(Result.class, (r, method, args) -> Flux.error(error)));
        var checked = new CompletableFuture<Boolean>();
        validation = Mono.deferContextual(ctx -> {
            assertEquals("store", ctx.get("tenant"));
            return Mono.fromFuture(checked);
        });
        var work = db.stream("select 1", List.of(), 8, sink).toCompletableFuture();
        sink.request(1);
        assertFalse(work.isDone());
        assertEquals(0, sink.terminals());
        checked.complete(false);
        assertSame(error, work.exceptionNow());
        assertSame(error, sink.failure());
        assertEquals(1, error.getSuppressed().length);
        assertTrue(error.getSuppressed()[0].getMessage().contains("validation failed"));
    }

    @Test
    void streamRequiresVerifiedTransactionAndPositiveBatchBeforeExecute() throws Exception {
        var db = connection(R2dbcDriver.POSTGRESQL);
        var sink = new ManualSubscriber<ReactiveResultSet.Row>();
        assertInstanceOf(IllegalStateException.class,
                db.stream("select 1", List.of(), 8, sink).toCompletableFuture().exceptionNow());
        autoCommit = false;
        var unverified = db.withContext(Context.empty(), raw -> false);
        assertInstanceOf(IllegalStateException.class,
                unverified.stream("select 1", List.of(), 8, sink).toCompletableFuture().exceptionNow());
        assertInstanceOf(IllegalArgumentException.class,
                db.stream("select 1", List.of(), 0, sink).toCompletableFuture().exceptionNow());
        var work = db.stream("select 1", List.of(), 8, sink);
        autoCommit = true;
        sink.request(1);
        assertInstanceOf(IllegalStateException.class, work.toCompletableFuture().exceptionNow());
        assertEquals(1, sink.terminals());
        assertNull(statementSql);
    }

    @ParameterizedTest
    @EnumSource(R2dbcDriver.class)
    void passesTheFetchSizeHintToEveryDriverOnFirstDemand(R2dbcDriver driver) throws Exception {
        autoCommit = false;
        results.add(result(1));
        var sink = new ManualSubscriber<ReactiveResultSet.Row>();
        var work = connection(driver).stream("select 1", List.of(), 8, sink);
        assertNull(statementSql);
        sink.request(1);
        assertEquals(8, fetchSize);
        assertEquals(1, executions);
        assertEquals(1, sink.awaitItems(1, Duration.ZERO).getFirst().get(0));
        assertNull(work.toCompletableFuture().resultNow());
        assertEquals(1, sink.terminals());
    }

    @Test
    void copiesBinaryColumnsBeforeTheRowExpiresAndDrainsEveryResult() {
        byte[] bytes = { 1, 2, 3 };
        var buffer = ByteBuffer.wrap(bytes, 1, 2);
        results.add(result(bytes, buffer));
        results.add(result());
        results.add(result(4L));
        var rows = connection(R2dbcDriver.MYSQL).select("select ...", List.of()).toCompletableFuture().join().rows();
        assertEquals(3, consumed);
        assertEquals(1, buffer.position());
        Arrays.fill(bytes, (byte) 0);
        assertArrayEquals(new byte[] { 1, 2, 3 }, (byte[]) rows.getFirst().get(0));
        assertArrayEquals(new byte[] { 2, 3 }, (byte[]) rows.getFirst().get(1));
        assertEquals(4L, rows.getLast().get(0));
    }

    @ParameterizedTest
    @EnumSource(value = R2dbcDriver.class, names = { "MYSQL", "MARIADB" })
    void noOpMissingNullAndDuplicateKeysNeverRetryTheInsert(R2dbcDriver driver) {
        var db = connection(driver);
        for (var scenario : List.of(List.of(result()), List.of(result((Object) null)),
                List.of(result(0L)), List.of(result(BigInteger.ZERO)), List.of(result(1L), result(2L), result()))) {
            results.clear();
            results.addAll(scenario);
            executions = consumed = 0;
            var failure = db.insertReturningKey("insert ...", List.of(), "item_id").toCompletableFuture().exceptionNow();
            assertInstanceOf(ExecutionException.class, failure);
            assertEquals("item_id", column);
            assertEquals(1, executions);
            assertEquals(results.size(), consumed);
        }
    }

    @Test
    void preservesUnsignedIdentityUntilTheOrmConvertsIt() {
        var key = new BigInteger("18446744073709551615");
        results.add(result(key));
        var id = connection(R2dbcDriver.MYSQL).insertReturningKey("insert ...", List.of(), "id");
        assertEquals(key, id.toCompletableFuture().resultNow());
        assertEquals(1, consumed);
    }

    @Test
    void oracleChecksThePhysicalColumnAndRejectsRowIdWithoutRetrying() {
        var db = connection(R2dbcDriver.ORACLE);
        var rowId = db.insertReturningKey("insert ...", List.of(), "rowid").toCompletableFuture();
        assertInstanceOf(IllegalArgumentException.class, rowId.exceptionNow());
        assertEquals(0, executions);
        for (String name : List.of("ROWID", "OTHER", "MixedId")) {
            keyName = name;
            results.clear();
            results.add(result(name.equals("ROWID") ? "AAABb" : BigDecimal.ZERO));
            var stage = db.insertReturningKey("insert ...", List.of(), "\"MixedId\"").toCompletableFuture();
            assertEquals("\"MixedId\"", column);
            if ("MixedId".equals(name))
                assertEquals(BigDecimal.ZERO, stage.join());
            else
                assertInstanceOf(ExecutionException.class, stage.exceptionNow());
        }
        assertEquals(3, executions);
        results.clear();
        for (var keys : List.of(result(), result((Object) null), result("AAABb"), result(1L, 2L))) {
            results.add(keys);
            var stage = db.insertReturningKey("insert ...", List.of(), "\"MixedId\"").toCompletableFuture();
            assertInstanceOf(ExecutionException.class, stage.exceptionNow());
            results.clear();
        }
        assertEquals(7, executions);
    }

    @Test
    void onlyRequestsKeysForVerifiedDriversAndNamedColumns() {
        var unsupported = connection(R2dbcDriver.POSTGRESQL).insertReturningKey("insert ...", List.of(), "id");
        assertInstanceOf(UnsupportedOperationException.class, unsupported.toCompletableFuture().exceptionNow());
        var unnamed = connection(R2dbcDriver.MYSQL).insertReturningKey("insert ...", List.of(), " ");
        assertInstanceOf(IllegalArgumentException.class, unnamed.toCompletableFuture().exceptionNow());
        assertEquals(0, executions);
    }
}
