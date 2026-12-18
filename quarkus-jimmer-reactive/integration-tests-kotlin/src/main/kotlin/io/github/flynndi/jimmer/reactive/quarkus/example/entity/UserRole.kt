package io.github.flynndi.jimmer.reactive.quarkus.example.entity

import org.babyfish.jimmer.sql.Entity
import org.babyfish.jimmer.sql.LogicalDeleted

@Entity
interface UserRole : BaseEntity {

    val userId: String

    val roleId: String

    @LogicalDeleted("true") val deleteFlag: Boolean
}
