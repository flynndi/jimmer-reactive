// Jimmer Reactive: Use resolver metadata in the APT model fixture.
package org.babyfish.jimmer.sql.model.inheritance;

import org.babyfish.jimmer.sql.*;

import java.util.List;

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
