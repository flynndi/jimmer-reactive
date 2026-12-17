package io.github.flynndi.jimmer.reactive.quarkus.it.model;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.Serialized;
import org.babyfish.jimmer.sql.Table;

@Entity
@Table(name = "jr_json_entry", schema = "pg_temp")
public interface JsonEntry {
    @Id
    long id();

    @Serialized
    Payload payload();

    record Payload(String displayName) {
    }
}
