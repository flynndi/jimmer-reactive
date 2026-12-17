package io.github.flynndi.jimmer.reactive.quarkus.it.fixture;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.GeneratedValue;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.Table;
import org.babyfish.jimmer.sql.Transient;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;

@Entity
@Table(name = "jr_tx_entry")
public interface TxEntry {
    @Id
    @GeneratedValue(generatorType = Ids.class)
    long id();

    @Transient(Label.class)
    String label();

    class Ids implements UserIdGenerator<Long> {
        private final AtomicLong sequence = new AtomicLong(300);

        @Override
        public Long generate(Class<?> type) {
            return sequence.incrementAndGet();
        }
    }

    class Label implements ReactiveTransientResolver<Long, String> {
        @Override
        public CompletionStage<Map<Long, String>> resolve(Collection<Long> ids, ReactiveJSqlClient client) {
            return CompletableFuture.completedFuture(ids.stream().collect(Collectors.toMap(id -> id, id -> "entry-" + id)));
        }
    }
}
