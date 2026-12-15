package org.babyfish.jimmer.sql.model.provider;

import org.babyfish.jimmer.sql.*;

@Entity
public interface ArchivableItem {
    @Id
    long id();

    @LogicalDeleted(generatorRef = "deletionStamp")
    long deleted();
}
