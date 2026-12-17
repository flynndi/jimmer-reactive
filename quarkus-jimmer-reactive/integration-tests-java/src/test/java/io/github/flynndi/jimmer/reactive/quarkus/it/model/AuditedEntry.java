package io.github.flynndi.jimmer.reactive.quarkus.it.model;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.Key;
import org.babyfish.jimmer.sql.Table;

@Entity
@Table(name = "jr_audited_entry")
public interface AuditedEntry {
    @Id
    long id();

    @Key
    String code();

    String audit();
}
