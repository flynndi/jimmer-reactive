package io.github.flynndi.jimmer.reactive.quarkus.it.smoke;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.transaction.Transactional;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.query.Example;
import org.babyfish.jimmer.sql.event.AssociationEvent;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.eclipse.microprofile.config.ConfigProvider;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.ReadingMemberProps;
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.TxEntry;
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.TxEntryDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.TxEntryFetcher;
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.TxEntryTable;
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;
import io.quarkus.runtime.QuarkusApplication;
import io.quarkus.runtime.annotations.QuarkusMain;
import io.quarkus.vertx.core.runtime.context.VertxContextSafetyToggle;
import io.smallrye.common.vertx.VertxContext;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.SqlConnection;

@QuarkusMain
public class NativeSmoke implements QuarkusApplication {

    @Inject
    Pool pool;
    @Inject
    Vertx vertx;
    @Inject
    Writer writer;
    @Inject
    Events events;

    @Singleton
    public static class Events {
        final List<String> changes = new ArrayList<>();

        void entry(@Observes EntityEvent<TxEntry> event) {
            changes.add(event.getType() + " " + event.getId());
        }

        void association(@Observes AssociationEvent event) {
            changes.add(event.getType() + " " + event.getAttachedTargetId());
        }
    }

    @Override
    public int run(String... args) throws Exception {
        var observer = pool.getConnection().await();
        try {
            var product = DatabaseProduct.fromName(observer.databaseMetadata().productName());
            String schema = ConfigProvider.getConfig().getOptionalValue("quarkus.jimmer-reactive.default-schema", String.class)
                    .orElse("");
            // Never clean up a schema or table unless this invocation created it.
            if (product == DatabaseProduct.POSTGRESQL) {
                if (!schema.matches("jr_native_[a-z0-9_]{1,48}"))
                    throw new IllegalArgumentException("Expected a fresh schema named jr_native_<suffix>");
                observer.query("create schema " + schema).execute().await();
                try {
                    String table = schema + ".jr_tx_entry";
                    String links = schema + ".jr_member_follow";
                    observer.query("create table " + table + " (id bigint primary key)").execute().await();
                    observer.query("create table " + links +
                            " (member_id bigint, followed_id bigint, primary key(member_id, followed_id))").execute().await();
                    verifyRollback(observer, table, links);
                } finally {
                    observer.query("drop schema " + schema + " cascade").execute().await();
                }
            } else {
                if (product == null || !schema.isEmpty())
                    throw new IllegalArgumentException("Use a supported database and its default schema");
                boolean oracle = product == DatabaseProduct.ORACLE;
                String id = oracle ? "number(19)" : "bigint";
                observer.query("create table jr_tx_entry (id " + id + " primary key)").execute().await();
                try {
                    verifyRollback(observer, "jr_tx_entry", null);
                } finally {
                    observer.query("drop table jr_tx_entry" + (oracle ? " purge" : "")).execute().await();
                }
            }
            System.out.println(product == DatabaseProduct.POSTGRESQL
                    ? "Native generated-model query and PostgreSQL entity and association rollback passed"
                    : "Native generated-model query and " + product + " rollback passed");
        } finally {
            observer.close().await();
        }
        return 0;
    }

    private void verifyRollback(SqlConnection observer, String table, String links) throws Exception {
        observer.query("insert into " + table + " values (300)").execute().await();
        var completed = new CompletableFuture<Void>();
        var context = VertxContext.getOrCreateDuplicatedContext(vertx);
        VertxContextSafetyToggle.setContextSafe(context, true);
        context.runOnContext(ignored -> Uni.createFrom().deferred(() -> writer.writeAndFail(links != null))
                .onItem().failWith(unused -> new AssertionError("Expected rollback failure"))
                .onFailure(ExpectedRollback.class).recoverWithNull()
                .subscribe().with(completed::complete, completed::completeExceptionally));
        completed.get(30, TimeUnit.SECONDS);
        var changes = events.changes;
        var expected = links == null ? List.of("DELETE 300", "INSERT 301") : List.of("DELETE 300", "INSERT 301", "ATTACH 7");
        if (!changes.equals(expected))
            throw new AssertionError("Unexpected pre-commit events " + changes);
        var entries = observer.query("select id from " + table).execute().await();
        if (entries.size() != 1 || entries.iterator().next().getLong(0) != 300L)
            throw new IllegalStateException("Expected only the original entry after rollback");
        if (links != null && observer.query("select member_id from " + links).execute().await().size() != 0)
            throw new IllegalStateException("Expected no links after rollback");
    }

    @ApplicationScoped
    public static class Writer {
        @Inject
        MutinyJSqlClient sql;

        @Transactional
        public Uni<Void> writeAndFail(boolean withLinks) {
            var model = TxEntryDraft.$.produce(draft -> {
            });
            var table = TxEntryTable.$;
            var inserted = sql.deleteById(TxEntry.class, 300L)
                    .invoke(deleted -> {
                        if (deleted.getAffectedRowCount(TxEntry.class) != 1) {
                            throw new AssertionError("Expected to delete the original entry");
                        }
                    })
                    .chain(ignored -> sql.saveCommand(model).setMode(SaveMode.INSERT_ONLY).execute())
                    .chain(saved -> sql.createQuery(table).where(table.id().eq(saved.getModifiedEntity().id()))
                            .select(table.fetch(TxEntryFetcher.$.label())).fetchOne());
            if (withLinks) {
                // Each lookup must see the uncommitted row on the transaction connection.
                inserted = inserted.call(row -> sql.getEntities().forUpdate().findOneById(TxEntry.class, row.id()))
                        .call(row -> sql.getEntities().findByExample(Example.of(row)).invoke(rows -> {
                            if (rows.size() != 1 || rows.getFirst().id() != row.id()) {
                                throw new AssertionError("Example query lost the uncommitted entry");
                            }
                        }))
                        .call(row -> sql.findMapByIds(TxEntryFetcher.$, List.of(row.id())).invoke(rows -> {
                            if (!rows.containsKey(row.id()))
                                throw new AssertionError("Missing entry in ID map");
                        }))
                        .call(row -> sql.getAssociations(ReadingMemberProps.FOLLOWING)
                                .insertIfAbsent(1L, 7L).invoke(count -> {
                                    if (count != 1)
                                        throw new AssertionError("Missing link insert");
                                }));
            }
            return inserted.chain(row -> row.id() == 301L && row.label().equals("entry-301")
                    ? Uni.createFrom().failure(new ExpectedRollback())
                    : Uni.createFrom()
                            .failure(new IllegalStateException("Unexpected generated ID or transient label")));
        }
    }

    private static class ExpectedRollback extends RuntimeException {
    }
}
