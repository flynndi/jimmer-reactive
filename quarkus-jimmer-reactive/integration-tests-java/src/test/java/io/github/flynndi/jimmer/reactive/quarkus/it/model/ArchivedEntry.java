package io.github.flynndi.jimmer.reactive.quarkus.it.model;

import org.babyfish.jimmer.sql.*;

@Entity
@Table(name = "jr_archived_entry", schema = "pg_temp")
public interface ArchivedEntry {
    @Id
    long id();

    @LogicalDeleted(generatorRef = "archiveClock")
    long deletedMillis();
}
