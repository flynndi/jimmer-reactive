package io.github.flynndi.jimmer.reactive.vertx.model;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;

@Entity
public interface Book {
    @Id
    long id();

    String name();
}
