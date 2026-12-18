package io.github.flynndi.jimmer.reactive.spring.example.entity;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.LogicalDeleted;

@Entity
public interface UserRole extends BaseEntity {
    String userId();

    String roleId();

    @LogicalDeleted("true")
    boolean deleteFlag();
}
