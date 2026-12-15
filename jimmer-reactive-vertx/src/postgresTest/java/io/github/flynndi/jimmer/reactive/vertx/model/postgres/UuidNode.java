package io.github.flynndi.jimmer.reactive.vertx.model.postgres;

import java.util.UUID;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.IdView;
import org.babyfish.jimmer.sql.ManyToOne;
import org.jspecify.annotations.Nullable;

@Entity
public interface UuidNode {
    @Id
    UUID id();

    @Nullable
    @ManyToOne
    UuidNode parent();

    @Nullable
    @IdView
    UUID parentId();
}
