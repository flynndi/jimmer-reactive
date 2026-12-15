// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.postgres.issue1125;

import java.time.LocalDateTime;
import java.util.List;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@Entity(microServiceName = "perm-service")
@Table(name = "issue1125_sys_role")
public interface SysRole {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    long id();

    @Nullable
    @LogicalDeleted("now")
    @Column(name = "deleted_at")
    LocalDateTime deletedAt();

    @ManyToMany(mappedBy = "roles")
    List<SysPerm> perms();
}
