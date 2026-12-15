// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.model.ld.validate;

import java.time.Instant;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@DatabaseValidationIgnore
@Entity
public interface InstantEntity {

    @Id
    long id();

    @Nullable
    @LogicalDeleted("now")
    Instant deletedTime();
}
