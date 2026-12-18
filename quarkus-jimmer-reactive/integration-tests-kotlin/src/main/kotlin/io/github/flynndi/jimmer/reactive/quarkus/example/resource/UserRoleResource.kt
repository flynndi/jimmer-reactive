package io.github.flynndi.jimmer.reactive.quarkus.example.resource

import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.UserRole
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.id
import io.quarkus.reactive.datasource.ReactiveDataSource
import io.smallrye.mutiny.Uni
import jakarta.ws.rs.*
import jakarta.ws.rs.core.MediaType

@Path("/roles")
@Produces(MediaType.APPLICATION_JSON)
class UserRoleResource(
    @ReactiveDataSource("roles") private val sql: MutinyKSqlClient,
    @ReactiveDataSource("roles") private val coroutine: ReactiveKSqlClient,
) {
    @GET
    fun list(): Uni<List<UserRole>> =
        sql.executeQuery(UserRole::class) {
            orderBy(table.id)
            select(table)
        }

    @GET
    @Path("/{id}")
    suspend fun find(@PathParam("id") id: Long): UserRole = coroutine.findById(UserRole::class, id) ?: throw NotFoundException()
}
