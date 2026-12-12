package io.github.flynndi.jimmer.reactive.quarkus.it;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

import java.util.List;

@Entity
@Table(name = "jr_filter_folder", schema = "pg_temp")
public interface FilterFolder {
    @Id
    long id();

    String name();

    @Nullable @ManyToOne
    FilterFolder parent();

    @OneToMany(mappedBy = "parent")
    List<FilterFolder> children();
}
