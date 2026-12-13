package org.babyfish.jimmer.sql.model.provider;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.ManyToOne;
import org.babyfish.jimmer.sql.Transient;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;

@Entity
public interface ResolverNode {
    @Id
    long id();

    String name();

    @ManyToOne
    @Nullable
    ResolverNode parent();

    @Transient(Label.class)
    String label();

    @Transient(ref = "related")
    List<ResolverNode> related();

    class Label implements ReactiveTransientResolver<Long, String> {
        @Override
        public CompletionStage<Map<Long, String>> resolve(Collection<Long> ids, ReactiveJSqlClient client) {
            var node = ResolverNodeTable.$;
            return client.createQuery(node).where(node.id().in(ids)).select(node.id(), node.name())
                    .execute().thenApply(rows -> {
                        Map<Long, String> labels = new LinkedHashMap<>();
                        rows.forEach(row -> labels.put(row.get_1(), row.get_2().toUpperCase(java.util.Locale.ROOT)));
                        return labels;
                    });
        }
    }
}
