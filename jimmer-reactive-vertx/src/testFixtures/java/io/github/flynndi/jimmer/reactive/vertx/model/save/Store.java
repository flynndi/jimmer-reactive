package io.github.flynndi.jimmer.reactive.vertx.model.save;

import java.util.List;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@Entity
public interface Store {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    long id();

    String name();

    @Nullable
    String website();

    @OneToMany(mappedBy = "store")
    List<StoreBook> books();
}
