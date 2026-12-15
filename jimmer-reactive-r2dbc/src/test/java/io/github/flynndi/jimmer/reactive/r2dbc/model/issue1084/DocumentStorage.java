// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.r2dbc.model.issue1084;

import org.babyfish.jimmer.sql.DatabaseValidationIgnore;
import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;

@Entity
@DatabaseValidationIgnore
public interface DocumentStorage {

    @Id
    long id();

    String fileName();

    byte[] fileContent();
}
