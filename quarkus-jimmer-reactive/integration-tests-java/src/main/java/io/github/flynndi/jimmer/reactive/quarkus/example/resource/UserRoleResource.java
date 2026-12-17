package io.github.flynndi.jimmer.reactive.quarkus.example.resource;

import java.util.List;

import jakarta.inject.Inject;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.*;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.smallrye.mutiny.Uni;

@Path("/roles")
@Produces(MediaType.APPLICATION_JSON)
public class UserRoleResource {
    @Inject
    @ReactiveDataSource("roles")
    MutinyJSqlClient sql;

    @GET
    public Uni<List<UserRole>> list() {
        var role = UserRoleTable.$;
        return sql.createQuery(role).orderBy(role.id()).select(role).execute();
    }
}
