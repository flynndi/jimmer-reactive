package io.github.flynndi.jimmer.reactive.spring.example.controller

import io.github.flynndi.jimmer.reactive.spring.ReactorKSqlClient
import io.github.flynndi.jimmer.reactive.spring.example.entity.UserRole
import io.github.flynndi.jimmer.reactive.spring.example.entity.id
import kotlinx.coroutines.reactor.awaitSingle
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RestController

@RestController
class UserRoleController(private val sql: ReactorKSqlClient) {
    @GetMapping("/roles")
    suspend fun list(): List<UserRole> =
        sql.executeQuery(UserRole::class) {
                orderBy(table.id)
                select(table)
            }
            .awaitSingle()
}
