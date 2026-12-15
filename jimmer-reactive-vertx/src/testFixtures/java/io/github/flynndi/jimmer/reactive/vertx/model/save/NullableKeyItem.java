package io.github.flynndi.jimmer.reactive.vertx.model.save;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@Entity
@KeyUniqueConstraint(noMoreUniqueConstraints = true, isNullNotDistinct = true)
public interface NullableKeyItem {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    long id();

    @Key
    @Nullable
    String sku();

    String description();
}
