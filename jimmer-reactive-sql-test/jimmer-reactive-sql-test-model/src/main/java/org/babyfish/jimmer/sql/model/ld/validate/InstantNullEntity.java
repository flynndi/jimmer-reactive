package org.babyfish.jimmer.sql.model.ld.validate;

import java.time.Instant;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@DatabaseValidationIgnore
@Entity
public interface InstantNullEntity {

    @Id
    long id();

    @Nullable
    @LogicalDeleted("null")
    Instant deletedTime();
}
