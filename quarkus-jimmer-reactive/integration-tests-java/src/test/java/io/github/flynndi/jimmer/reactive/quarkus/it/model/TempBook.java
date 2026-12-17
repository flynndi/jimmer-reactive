package io.github.flynndi.jimmer.reactive.quarkus.it.model;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.Table;

@Entity
@Table(name = "jimmer_book", schema = "pg_temp")
public interface TempBook {
    @Id
    long id();

    String name();
}
