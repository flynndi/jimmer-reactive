// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.offline.inheritance;

import java.util.List;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@MappedSuperclass
public interface AdministratorBase extends NamedEntity {

    @ManyToMany
    @JoinTable(name = "ADMINISTRATOR_ROLE_MAPPING", joinColumnName = "ADMINISTRATOR_ID", inverseJoinColumnName = "ROLE_ID", deletedWhenEndpointIsLogicallyDeleted = true)
    List<Role> getRoles();

    @OneToOne(mappedBy = "administrator")
    @Nullable
    AdministratorMetadata getMetadata();
}
