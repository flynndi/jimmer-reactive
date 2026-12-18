package io.github.flynndi.jimmer.reactive.quarkus.example.config

import io.github.flynndi.jimmer.reactive.quarkus.example.entity.UserRole
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.userId
import io.quarkus.reactive.datasource.ReactiveDataSource
import jakarta.inject.Singleton
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.kt.filter.KFilter
import org.babyfish.jimmer.sql.kt.filter.KFilterArgs
import org.eclipse.microprofile.config.inject.ConfigProperty

@Singleton
@ReactiveDataSource("roles")
class UserRoleFilter(@ConfigProperty(name = "example.user") private val user: String) : KFilter<UserRole> {
    override fun filter(args: KFilterArgs<UserRole>) {
        args.where(args.table.userId eq user)
    }
}
