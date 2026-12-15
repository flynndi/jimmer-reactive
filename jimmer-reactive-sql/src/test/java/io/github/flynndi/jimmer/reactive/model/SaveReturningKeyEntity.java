// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.model;

import java.time.LocalDate;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.Key;
import org.babyfish.jimmer.sql.KeyUniqueConstraint;

@Entity
@KeyUniqueConstraint
public interface SaveReturningKeyEntity {

    @Id
    long id();

    @Key
    LocalDate dateKey();

    @Key
    SaveReturningKeyEnum enumKey();

    String valueText();
}
