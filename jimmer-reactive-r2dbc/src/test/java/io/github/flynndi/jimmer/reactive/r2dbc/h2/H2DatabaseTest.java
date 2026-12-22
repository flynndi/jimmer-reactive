package io.github.flynndi.jimmer.reactive.r2dbc.h2;

import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.dialect.H2Dialect;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcDriver;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcTestSupport;
import io.github.flynndi.jimmer.reactive.r2dbc.model.issue1084.DocumentStorage;
import io.github.flynndi.jimmer.reactive.r2dbc.model.issue1084.DocumentStorageTable;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import reactor.adapter.JdkFlowAdapter;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

class H2DatabaseTest extends R2dbcTestSupport {

    private final List<String> statements = new ArrayList<>();

    H2DatabaseTest() {
        super(NativeDatabases.h2(), new H2Dialect());
    }

    private ReactiveJSqlClient client(Class<?> type) {
        return recordingClient(sql -> statements.add(sql.toLowerCase(Locale.ROOT)), type);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void fetchSizeLimitsNeitherSequenceEvaluationNorMaterialization(boolean bind) throws Exception {
        int rows = 10_000;
        await(db.update("create sequence observed start with 1 no cache", List.of()));
        await(Mono.from(connection.beginTransaction()).toFuture());
        try (AutoCloseable rollback = () -> await(Mono.from(connection.rollbackTransaction()).toFuture())) {
            var sql = "select next value for observed from system_range(1, " + (bind ? "$1" : rows) + ")";
            var statement = connection.createStatement(sql).fetchSize(8);
            if (bind)
                statement.bind(0, rows);
            var mapped = new AtomicInteger();
            var values = Flux.from(statement.execute()).concatMap(result -> result.map((row, metadata) -> {
                mapped.incrementAndGet();
                return row.get(0, Long.class);
            }), 1);
            var sink = new ManualSubscriber<Long>();
            JdkFlowAdapter.publisherToFlowPublisher(values).subscribe(sink);
            try {
                sink.request(2);
                assertEquals(List.of(1L, 2L), sink.awaitItems(2, Duration.ofSeconds(5)));
                assertEquals(2, mapped.get());
                assertEquals(rows + 1L, nextSequenceValue());
                sink.request(1);
                assertEquals(List.of(1L, 2L, 3L), sink.awaitItems(3, Duration.ofSeconds(5)));
            } finally {
                sink.cancel();
            }
            assertEquals(3, mapped.get());
            assertEquals(0, sink.terminals());
            var rejected = db.stream(sql, bind ? List.of(rows) : List.of(), 8, new ManualSubscriber<ReactiveResultSet.Row>());
            assertInstanceOf(UnsupportedOperationException.class,
                    assertThrows(ExecutionException.class, () -> await(rejected)).getCause());
            assertEquals(rows + 1L, nextSequenceValue());
        }
    }

    private long nextSequenceValue() throws Exception {
        var sql = "select base_value from information_schema.sequences where sequence_name = 'OBSERVED'";
        return ((Number) await(db.select(sql, List.of())).rows().getFirst().get(0)).longValue();
    }

    @Test
    void nativeModePreservesBinaryMarkersAndReadsBothProjections() throws Exception {
        assertEquals(R2dbcDriver.H2, R2dbcDriver.from(factory));
        assertEquals("H2", db.databaseProductName());
        var mode = await(db.select("select setting_value from information_schema.settings where setting_name = 'MODE'",
                List.of())).rows().getFirst();
        assertEquals("REGULAR", mode.get(0));
        assertThrows(ClassNotFoundException.class, () -> Class.forName("io.r2dbc.postgresql.PostgresqlConnectionFactory"));
        await(db.update("create table DOCUMENT_STORAGE(ID bigint primary key, FILE_NAME varchar, FILE_CONTENT varbinary)",
                List.of()));
        var bytes = new byte[] { 0, -128, -1 };
        await(db.update("insert into document_storage values (1, 'MiXeD', $1)", List.of(bytes)));

        var client = client(DocumentStorage.class);
        var table = DocumentStorageTable.$;
        var name = await(client.createQuery(table).where(table.fileContent().eq(bytes), table.id().eq(1L))
                .select(table.fileName()).fetchOne());
        assertEquals("MiXeD", name);
        assertTrue(statements.getFirst().contains("$1::varbinary"), statements::toString);
        assertTrue(statements.getFirst().contains("$2"), statements::toString);

        var row = await(client.createQuery(table).where(table.fileName().eq(name)).select(table).fetchOne());
        assertEquals(1L, row.id());
        assertEquals(name, row.fileName());
        assertArrayEquals(bytes, row.fileContent());
    }

    @Test
    void bindsEachValueInAMultiIdPredicate() throws Exception {
        await(db.update("create table DOCUMENT_STORAGE(ID bigint primary key)", List.of()));
        await(db.update("insert into DOCUMENT_STORAGE values (1), (2), (3)", List.of()));
        var table = DocumentStorageTable.$;
        var ids = await(client(DocumentStorage.class).createQuery(table)
                .where(table.id().in(List.of(3L, 1L))).orderBy(table.id()).select(table.id()).execute());
        assertEquals(List.of(1L, 3L), ids);
        assertTrue(statements.getFirst().contains(" in ($1, $2)"), statements::toString);
    }

    @Test
    void closingTheLastConnectionDiscardsTheNamedDatabase() throws Exception {
        await(db.update("create table SAMPLE(ID bigint)", List.of()));
        closeConnection();
        connection = null;
        openConnection();
        var rows = await(db.select("select count(*) from information_schema.tables where table_name = 'SAMPLE'",
                List.of())).rows();
        assertEquals(0L, rows.getFirst().get(0));
    }

    @Test
    void finalTableReturnsIdentityAndUpdatedColumnsInsideTheCallersTransaction() throws Exception {
        await(db.update("create table SYS_USER(ID bigint generated by default as identity (start with 41) primary key, " +
                "ACCOUNT varchar(32) unique, DESCRIPTION varchar(32) default 'generated')", List.of()));
        var client = client(SysUser.class);
        var fields = SysUserFetcher.$.account().description();
        await(Mono.from(connection.beginTransaction()).toFuture());
        try {
            var input = SysUserDraft.$.produce(d -> d.setAccount("first"));
            var inserted = await(client.saveCommand(input).setMode(INSERT_ONLY).setSaveReturningEnabled()
                    .execute(fields)).getModifiedEntity();
            assertEquals(41L, inserted.id());
            assertEquals("generated", inserted.description());
            var edit = SysUserDraft.$.produce(d -> d.setId(inserted.id()).setDescription(null));
            var updated = await(client.saveCommand(edit).setMode(UPDATE_ONLY).setSaveReturningEnabled()
                    .setSaveResultReadsAllProperties().execute(fields)).getModifiedEntity();
            assertEquals(41L, updated.id());
            assertEquals("first", updated.account());
            assertNull(updated.description());
            assertEquals(2, statements.size(), statements::toString);
            assertTrue(statements.getFirst().contains(" from final table (insert into "), statements::toString);
            assertTrue(statements.getLast().contains(" from final table (update "), statements::toString);
            assertEquals(updated, await(client.findById(fields, inserted.id())));
        } finally {
            await(Mono.from(connection.rollbackTransaction()).toFuture());
        }
        assertNull(await(client.findById(fields, 41L)));
    }
}
