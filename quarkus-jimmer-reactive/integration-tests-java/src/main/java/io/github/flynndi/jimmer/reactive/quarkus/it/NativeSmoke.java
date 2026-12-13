package io.github.flynndi.jimmer.reactive.quarkus.it;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.transaction.Transactional;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.query.Example;
import org.babyfish.jimmer.sql.event.AssociationEvent;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.eclipse.microprofile.config.ConfigProvider;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.quarkus.arc.properties.IfBuildProperty;
import io.quarkus.runtime.QuarkusApplication;
import io.quarkus.runtime.annotations.QuarkusMain;
import io.quarkus.vertx.core.runtime.context.VertxContextSafetyToggle;
import io.smallrye.common.vertx.VertxContext;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;

@QuarkusMain(name = "native-smoke")
public class NativeSmoke implements QuarkusApplication {

    @Inject
    Instance<Pool> pools;
    @Inject
    Vertx vertx;
    @Inject
    Writer writer;
    @Inject
    Instance<Events> events;

    @Singleton
    @IfBuildProperty(name = "quarkus.package.main-class", stringValue = "native-smoke")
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
        // CREATE without IF NOT EXISTS ensures cleanup can only remove the schema this run created.
        String schema = ConfigProvider.getConfig().getValue("quarkus.jimmer-reactive.default-schema", String.class);
        if (!schema.matches("jr_native_[a-z0-9_]{1,48}")) {
            throw new IllegalArgumentException("Expected a fresh schema named jr_native_<suffix>");
        }
        var observer = pools.get().getConnection().await();
        try {
            observer.query("create schema " + schema).execute().await();
            try {
                String table = schema + ".jr_tx_entry";
                observer.query("create table " + table + " (id bigint primary key)").execute().await();
                observer.query("insert into " + table + " values (300)").execute().await();
                String links = schema + ".jr_member_follow";
                observer.query("create table " + links +
                        " (member_id bigint, followed_id bigint, primary key(member_id, followed_id))").execute().await();
                var completed = new CompletableFuture<Void>();
                var context = VertxContext.getOrCreateDuplicatedContext(vertx);
                VertxContextSafetyToggle.setContextSafe(context, true);
                context.runOnContext(ignored -> Uni.createFrom().deferred(writer::writeAndFail)
                        .onItem().failWith(unused -> new AssertionError("Expected rollback failure"))
                        .onItem()
                        .failWith(ignoredItem -> new AssertionError("Expected the transaction to propagate its failure"))
                        .onFailure(ExpectedRollback.class).recoverWithNull()
                        .subscribe().with(completed::complete, completed::completeExceptionally));
                completed.get(30, TimeUnit.SECONDS);
                var changes = events.get().changes;
                if (!changes.equals(List.of("DELETE 300", "INSERT 301", "ATTACH 7"))) {
                    throw new AssertionError("Unexpected pre-commit events " + changes);
                }
                var entries = observer.query("select id from " + table).execute().await();
                if (entries.size() != 1 || entries.iterator().next().getLong(0) != 300L ||
                        observer.query("select member_id from " + links).execute().await().size() != 0) {
                    throw new IllegalStateException("Expected only the original entry and no links after rollback");
                }
            } finally {
                observer.query("drop schema " + schema + " cascade").execute().await();
            }
        } finally {
            observer.close().await();
        }
        System.out.println("Native generated-model query and PostgreSQL entity and association rollback passed");
        return 0;
    }

    @ApplicationScoped
    public static class Writer {
        @Inject
        Instance<MutinyJSqlClient> clients;

        @Transactional
        public Uni<Void> writeAndFail() {
            var sql = clients.get();
            var model = TxEntryDraft.$.produce(draft -> {
            });
            var table = TxEntryTable.$;
            return sql.deleteById(TxEntry.class, 300L)
                    .invoke(deleted -> {
                        if (deleted.getAffectedRowCount(TxEntry.class) != 1) {
                            throw new AssertionError("Expected to delete the original entry");
                        }
                    })
                    .chain(ignored -> sql.saveCommand(model).setMode(SaveMode.INSERT_ONLY).execute())
                    .chain(saved -> sql.createQuery(table).where(table.id().eq(saved.getModifiedEntity().id()))
                            .select(table.fetch(TxEntryFetcher.$.label())).fetchOne())
                    // Each lookup must see the uncommitted row on the transaction connection.
                    .call(row -> sql.getEntities().forUpdate().findOneById(TxEntry.class, row.id()))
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
                            }))
                    .chain(row -> row.id() == 301L && row.label().equals("entry-301")
                            ? Uni.createFrom().failure(new ExpectedRollback())
                            : Uni.createFrom()
                                    .failure(new IllegalStateException("Unexpected generated ID or transient label")));
        }
    }

    private static class ExpectedRollback extends RuntimeException {
    }
}
