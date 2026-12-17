package io.github.flynndi.jimmer.reactive.quarkus.example.resource;

import jakarta.inject.Inject;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.*;
import io.smallrye.mutiny.Uni;

@Path("/trees")
@Produces(MediaType.APPLICATION_JSON)
public class TreeNodeResource {
    @Inject
    MutinyJSqlClient sql;

    @GET
    @Path("/{id}")
    public Uni<TreeNode> find(@PathParam("id") long id) {
        return sql.findById(TreeNodeFetcher.$.name().recursiveChildNodes(it -> it.depth(3)), id)
                .onItem().ifNull().failWith(NotFoundException::new);
    }
}
