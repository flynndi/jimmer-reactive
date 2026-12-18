package io.github.flynndi.jimmer.reactive.quarkus.example.entity

import org.babyfish.jimmer.sql.Id
import org.babyfish.jimmer.sql.MappedSuperclass

@MappedSuperclass
interface BaseEntity {

    @Id val id: Long
}
