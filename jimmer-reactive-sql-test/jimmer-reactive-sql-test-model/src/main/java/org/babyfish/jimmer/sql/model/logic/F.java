package org.babyfish.jimmer.sql.model.logic;

import java.time.Instant;

import org.babyfish.jimmer.sql.DatabaseValidationIgnore;
import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.LogicalDeleted;
import org.babyfish.jimmer.sql.Table;
import org.jspecify.annotations.Nullable;

@Entity
@DatabaseValidationIgnore
@Table(name = "JIMMER_TEST_DB.F.TABLE_F")
public interface F {

    @Id
    long id();

    @Nullable
    @LogicalDeleted("null")
    Instant deletedTime();
}
