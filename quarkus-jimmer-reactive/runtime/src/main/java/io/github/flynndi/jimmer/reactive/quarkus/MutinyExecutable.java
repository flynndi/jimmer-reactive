package io.github.flynndi.jimmer.reactive.quarkus;

import io.smallrye.mutiny.Uni;

/** Each subscription executes the command in the subscriber's connection scope. */
@FunctionalInterface
public interface MutinyExecutable<R> {

    Uni<R> execute();
}
