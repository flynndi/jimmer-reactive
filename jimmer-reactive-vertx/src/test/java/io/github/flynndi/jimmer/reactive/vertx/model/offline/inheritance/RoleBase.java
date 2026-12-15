// Jimmer Reactive: Use resolver metadata in the APT model fixture.
package io.github.flynndi.jimmer.reactive.vertx.model.offline.inheritance;

import java.util.List;

import org.babyfish.jimmer.sql.*;

@MappedSuperclass
public interface RoleBase extends NamedEntity {

    @OneToMany(mappedBy = "role")
    List<Permission> getPermissions();

    @ManyToMany(mappedBy = "roles")
    List<Administrator> administrators();

    @Transient(ref = "rolePermissionCountResolver")
    int getPermissionCount();

    @IdView("permissions")
    List<Long> permissionIds();
}
