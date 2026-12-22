package io.github.flynndi.jimmer.reactive.spring.client;

import static java.util.Map.entry;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.spring.*;
import io.github.flynndi.jimmer.reactive.testing.ReactiveApiParity;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

class ReactorApiParityTest {

    private static final Map<Class<?>, Class<?>> BUSINESS_TYPES = Map.ofEntries(
            entry(ReactiveJSqlClient.class, ReactorJSqlClient.class),
            entry(ReactiveEntities.class, ReactorEntities.class),
            entry(ReactiveAssociations.class, ReactorAssociations.class),
            entry(ReactiveAssociationSaveCommand.class, ReactorAssociationSaveCommand.class),
            entry(ReactiveExecutable.class, ReactorExecutable.class),
            entry(ReactiveDeleteCommand.class, ReactorDeleteCommand.class),
            entry(ReactiveSimpleEntitySaveCommand.class, ReactorSimpleEntitySaveCommand.class),
            entry(ReactiveBatchEntitySaveCommand.class, ReactorBatchEntitySaveCommand.class),
            entry(ReactiveMutableUpdate.class, ReactorMutableUpdate.class),
            entry(ReactiveMutableInsert.class, ReactorMutableInsert.class),
            entry(ReactiveMutableUpsert.class, ReactorMutableUpsert.class),
            entry(ReactiveReturningSelectable.class, ReactorReturningSelectable.class),
            entry(ReactiveMutableDelete.class, ReactorMutableDelete.class),
            entry(ReactiveMutableRootQuery.class, ReactorMutableRootQuery.class),
            entry(ReactiveRootSelectable.class, ReactorRootSelectable.class),
            entry(ReactiveConfigurableRootQuery.class, ReactorConfigurableRootQuery.class),
            entry(ReactiveTypedRootQuery.class, ReactorTypedRootQuery.class));

    @Test
    void exposesEveryCoreBusinessMethodWithItsReactorSignature() {
        ReactiveApiParity.verify(BUSINESS_TYPES, Mono.class, Flux.class);
    }
}
