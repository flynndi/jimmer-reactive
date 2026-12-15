// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.postgres.issue1125;

import java.time.LocalDateTime;
import java.util.List;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@Entity(microServiceName = "perm-service")
@Table(name = "issue1125_sys_perm")
public interface SysPerm {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    long id();

    @Nullable
    @LogicalDeleted("now")
    @Column(name = "deleted_at")
    LocalDateTime deletedAt();

    @ManyToMany
    @JoinTable(name = "issue1125_mp_role_perm", joinColumnName = "perm_id", inverseJoinColumnName = "role_id", logicalDeletedFilter = @JoinTable.LogicalDeletedFilter(columnName = "deleted_at", type = LocalDateTime.class, nullable = true, value = "now"))
    List<SysRole> roles();
}
