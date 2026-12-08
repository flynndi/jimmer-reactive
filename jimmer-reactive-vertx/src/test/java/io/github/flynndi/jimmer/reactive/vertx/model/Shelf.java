package io.github.flynndi.jimmer.reactive.vertx.model;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.ManyToOne;

@Entity
public interface Shelf {
    @Id
    long id();

    @ManyToOne
    Book book();
}
