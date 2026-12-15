// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.offline.inheritance;

import org.babyfish.jimmer.sql.*;

@Entity
@KeyUniqueConstraint
public interface Administrator extends AdministratorBase, UserInfo {

    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Id
    long getId();
}
