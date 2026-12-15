package io.github.flynndi.jimmer.reactive.vertx.model.save;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import org.babyfish.jimmer.sql.*;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.jspecify.annotations.Nullable;

@Entity
@KeyUniqueConstraint
public interface GeneratedNode {
    @Id
    @GeneratedValue(generatorType = NodeIds.class)
    long id();

    @Key
    String name();

    @Nullable
    String label();

    @Nullable
    @ManyToOne
    GeneratedNode parent();

    @OneToMany(mappedBy = "parent")
    List<GeneratedNode> children();

    class NodeIds implements UserIdGenerator<Long> {
        private final AtomicLong next;

        public NodeIds(long first) {
            next = new AtomicLong(first);
        }

        @Override
        public Long generate(Class<?> type) {
            return next.getAndIncrement();
        }
    }
}
