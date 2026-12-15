package io.github.flynndi.jimmer.reactive.vertx.model.save;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@Entity
@KeyUniqueConstraint(noMoreUniqueConstraints = true)
public interface StockItem {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    long id();

    @Key
    String sku();

    @Nullable
    String description();
}
