package io.github.flynndi.jimmer.reactive.vertx.model.save;

import org.babyfish.jimmer.sql.*;

@Entity
public interface StoreBook {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    long id();

    String name();

    @ManyToOne
    Store store();
}
