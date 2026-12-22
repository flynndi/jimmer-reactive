package io.github.flynndi.jimmer.reactive.quarkus.it.mutiny;

import static java.util.Map.entry;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.quarkus.*;
import io.github.flynndi.jimmer.reactive.testing.ReactiveApiParity;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;

class MutinyApiParityTest {

    private static final Map<Class<?>, Class<?>> BUSINESS_TYPES = Map.ofEntries(
            entry(ReactiveJSqlClient.class, MutinyJSqlClient.class),
            entry(ReactiveEntities.class, MutinyEntities.class),
            entry(ReactiveAssociations.class, MutinyAssociations.class),
            entry(ReactiveAssociationSaveCommand.class, MutinyAssociationSaveCommand.class),
            entry(ReactiveExecutable.class, MutinyExecutable.class),
            entry(ReactiveDeleteCommand.class, MutinyDeleteCommand.class),
            entry(ReactiveSimpleEntitySaveCommand.class, MutinySimpleEntitySaveCommand.class),
            entry(ReactiveBatchEntitySaveCommand.class, MutinyBatchEntitySaveCommand.class),
            entry(ReactiveMutableUpdate.class, MutinyMutableUpdate.class),
            entry(ReactiveMutableInsert.class, MutinyMutableInsert.class),
            entry(ReactiveMutableUpsert.class, MutinyMutableUpsert.class),
            entry(ReactiveReturningSelectable.class, MutinyReturningSelectable.class),
            entry(ReactiveMutableDelete.class, MutinyMutableDelete.class),
            entry(ReactiveMutableRootQuery.class, MutinyMutableRootQuery.class),
            entry(ReactiveRootSelectable.class, MutinyRootSelectable.class),
            entry(ReactiveConfigurableRootQuery.class, MutinyConfigurableRootQuery.class),
            entry(ReactiveTypedRootQuery.class, MutinyTypedRootQuery.class));

    @Test
    void exposesEveryCoreBusinessMethodWithItsMutinySignature() {
        ReactiveApiParity.verify(BUSINESS_TYPES, Uni.class, Multi.class);
    }
}
