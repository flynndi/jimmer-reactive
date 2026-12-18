package io.github.flynndi.jimmer.reactive.spring.example.config

import io.github.flynndi.jimmer.reactive.spring.example.entity.UserRole
import io.github.flynndi.jimmer.reactive.spring.example.entity.userId
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.kt.filter.KFilter
import org.babyfish.jimmer.sql.kt.filter.KFilterArgs
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component

@Component
class UserRoleFilter(@Value("\${example.user}") private val user: String) : KFilter<UserRole> {
    override fun filter(args: KFilterArgs<UserRole>) {
        args.where(args.table.userId eq user)
    }
}
