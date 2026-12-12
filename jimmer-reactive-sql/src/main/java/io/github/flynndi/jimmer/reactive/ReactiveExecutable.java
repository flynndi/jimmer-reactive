package io.github.flynndi.jimmer.reactive;

import java.util.concurrent.CompletionStage;

/** A prepared operation using the connection scope of its owning client. */
@FunctionalInterface
public interface ReactiveExecutable<R> {

    CompletionStage<R> execute();
}
