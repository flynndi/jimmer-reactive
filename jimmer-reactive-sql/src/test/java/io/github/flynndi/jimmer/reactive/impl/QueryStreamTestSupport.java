package io.github.flynndi.jimmer.reactive.impl;

import static java.util.concurrent.CompletableFuture.completedFuture;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.Flow;
import java.util.function.LongConsumer;

import org.babyfish.jimmer.sql.model.DatabaseItem;
import org.babyfish.jimmer.sql.model.DatabaseItemTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.runtime.ParameterMarkers;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;

abstract class QueryStreamTestSupport {

    final Driver driver = new Driver();
    final ManualSubscriber<Long> sink = new ManualSubscriber<>();
    final List<String> events = new ArrayList<>();
    CompletionStage<Driver> acquisition = completedFuture(driver);
    final CompletableFuture<Void> released = new CompletableFuture<>();
    final ReactiveConnectionManager manager = ReactiveConnectionManager.of(() -> {
        events.add("acquire");
        return acquisition;
    }, connection -> {
        events.add("release");
        return released;
    });

    ReactiveJSqlClient.Builder builder() {
        return builder(DatabaseItem.class);
    }

    ReactiveJSqlClient.Builder builder(Class<?> model) {
        return ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(model))
                .setConnectionManager(manager);
    }

    static ReactiveTypedRootQuery<Long> query(ReactiveJSqlClient client, int limit) {
        var t = DatabaseItemTable.$;
        return client.createQuery(t).where(t.id().gt(7L))
                .select(t.id()).limit(limit);
    }

    Flow.Publisher<Long> publisher(int batchSize) {
        return query(builder().build(), Integer.MAX_VALUE).stream(batchSize);
    }

    class Driver extends StubConnection implements Flow.Subscription {
        final List<Long> requests = new ArrayList<>();
        final CompletableFuture<Void> closed = new CompletableFuture<>();
        Flow.Subscriber<? super ReactiveResultSet.Row> rows;
        LongConsumer read = n -> {
        };
        boolean active = true;
        boolean delayed;
        int cancellations;
        int batchSize;
        String sql;
        List<Object> variables;

        CompletionStage<ReactiveResultSet> lookup;
        String lookupSql;

        @Override
        public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
            lookupSql = sql;
            return lookup != null ? lookup : super.select(sql, args);
        }

        @Override
        public Executor streamBatchExecutor() {
            return Runnable::run;
        }

        @Override
        public boolean isTransactionActive() {
            return active;
        }

        @Override
        public String renderSql(String sql, List<Integer> positions, int count) {
            return ParameterMarkers.POSTGRES.render(sql, positions, count);
        }

        @Override
        public CompletionStage<Void> stream(String sql, List<Object> args, int size,
                Flow.Subscriber<? super ReactiveResultSet.Row> subscriber) {
            this.sql = sql;
            batchSize = size;
            variables = args;
            rows = subscriber;
            if (!delayed)
                rows.onSubscribe(this);
            return closed;
        }

        @Override
        public void request(long n) {
            requests.add(n);
            read.accept(n);
        }

        @Override
        public void cancel() {
            cancellations++;
        }

        void emit(Object id) {
            ReactiveResultSet.Row row = index -> id;
            rows.onNext(row);
        }
    }
}
