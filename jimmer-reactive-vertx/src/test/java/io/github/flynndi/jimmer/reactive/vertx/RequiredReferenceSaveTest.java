package io.github.flynndi.jimmer.reactive.vertx;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.REPLACE;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.model.offline.save.RequiredLink;
import io.github.flynndi.jimmer.reactive.vertx.model.offline.save.RequiredLinkDraft;
import io.github.flynndi.jimmer.reactive.vertx.model.offline.save.RequiredLinkProps;

class RequiredReferenceSaveTest {

    @Test
    void rejectsExplicitNullForInsertAndUpdateBeforeAcquisition() {
        var client = ReactiveJSqlClient.newBuilder().setEntityManager(new EntityManager(RequiredLink.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(ReactiveConnectionManager.<ReactiveConnection> of(
                        () -> fail("Unexpected connection acquisition"), unused -> fail("Unexpected release")))
                .build();
        var inserted = RequiredLinkDraft.$.produce(d -> d.setParent(null));
        var updated = RequiredLinkDraft.$.produce(inserted, d -> d.setId(1L));
        assertNullTarget(client.save(inserted, INSERT_ONLY, REPLACE));
        assertNullTarget(client.save(updated, UPDATE_ONLY, REPLACE));
    }

    private static void assertNullTarget(CompletionStage<?> save) {
        var exception = assertInstanceOf(SaveException.NullTarget.class, save.toCompletableFuture().exceptionNow());
        assertEquals(RequiredLinkProps.PARENT.unwrap(), exception.getPath().getProp());
    }
}
