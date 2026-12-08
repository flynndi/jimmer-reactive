package io.github.flynndi.jimmer.reactive;

import java.util.List;
import java.util.concurrent.CompletionStage;

public interface ReactiveConfigurableRootQuery<R> {

    ReactiveConfigurableRootQuery<R> limit(int limit);

    ReactiveConfigurableRootQuery<R> offset(long offset);

    ReactiveConfigurableRootQuery<R> limit(int limit, long offset);

    CompletionStage<List<R>> execute();
}
