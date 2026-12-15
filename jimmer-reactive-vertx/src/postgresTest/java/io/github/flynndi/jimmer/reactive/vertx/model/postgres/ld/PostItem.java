// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.postgres.ld;

import java.util.UUID;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@Entity
@Table(name = "post2_item")
public interface PostItem {

    @Id
    long id();

    String name();

    @LogicalDeleted
    UUID deletedUUID();

    @ManyToOne
    @OnDissociate(DissociateAction.SET_NULL)
    @Nullable
    Post post();
}
