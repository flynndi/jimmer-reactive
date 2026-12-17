package io.github.flynndi.jimmer.reactive.quarkus.it.model;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.Table;

@Entity
@Table(name = "${mapping.table:jr_mapped_entry}")
public interface MappedEntry {
    @Id
    long id();
}
