// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.offline.inheritance;

import org.babyfish.jimmer.sql.*;

@Entity
@KeyUniqueConstraint
public interface AdministratorMetadata extends AdministratorMetadataBase, UserInfo {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    long getId();
}
