package io.github.flynndi.jimmer.reactive.vertx.model.save;

import org.babyfish.jimmer.sql.*;

@Entity
public interface ArchivableItem {
    @Id long id();

    @LogicalDeleted(generatorRef = "deletionStamp")
    long deleted();
}
