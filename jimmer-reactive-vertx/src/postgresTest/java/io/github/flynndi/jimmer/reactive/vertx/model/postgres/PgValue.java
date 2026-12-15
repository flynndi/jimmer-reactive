package io.github.flynndi.jimmer.reactive.vertx.model.postgres;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@Entity
public interface PgValue {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    long id();

    @Column(sqlElementType = "text")
    String @Nullable [] tags();

    @Column(sqlType = "jsonb")
    @Nullable
    String document();
}
