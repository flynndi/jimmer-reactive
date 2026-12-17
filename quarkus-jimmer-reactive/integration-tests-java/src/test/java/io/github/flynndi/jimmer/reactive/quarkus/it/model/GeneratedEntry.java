package io.github.flynndi.jimmer.reactive.quarkus.it.model;

import org.babyfish.jimmer.sql.*;

@Entity
@Table(name = "jr_generated_entry", schema = "pg_temp")
public interface GeneratedEntry {
    @Id
    @GeneratedValue(generatorRef = "entryIds")
    long id();

    String name();

    @Transient(ref = "entryLabel")
    String label();
}
