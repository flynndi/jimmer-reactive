package io.github.flynndi.jimmer.reactive.spring;

import reactor.core.publisher.Mono;

/** Each subscription executes the command in the subscriber's connection scope. */
@FunctionalInterface
public interface ReactorExecutable<R> {

    Mono<R> execute();
}
