package io.github.flynndi.jimmer.reactive.vertx.model.offline;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.ManyToOne;

import io.github.flynndi.jimmer.reactive.vertx.model.Book;

@Entity
public interface Shelf {
    @Id
    long id();

    @ManyToOne
    Book book();
}
