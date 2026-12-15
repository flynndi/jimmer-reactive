package io.github.flynndi.jimmer.reactive.vertx.model.offline.save;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@Entity
public interface RequiredLink {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    long id();

    @Nullable
    @ManyToOne(inputNotNull = true)
    RequiredLink parent();
}
