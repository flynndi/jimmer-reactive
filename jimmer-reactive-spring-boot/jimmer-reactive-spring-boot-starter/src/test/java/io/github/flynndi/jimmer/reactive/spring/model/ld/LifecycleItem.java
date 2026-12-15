// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.spring.model.ld;

import org.babyfish.jimmer.sql.*;

@Entity
@KeyUniqueConstraint
public interface LifecycleItem {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    long id();

    @Key
    String code();

    String name();

    @Default("NEW")
    @LogicalDeleted("DELETED")
    Status status();

    enum Status {
        NEW,
        RUNNING,
        DELETED
    }
}
