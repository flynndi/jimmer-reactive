package io.github.flynndi.jimmer.reactive.quarkus.it.support;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import io.smallrye.mutiny.Uni;

public final class TestUtils {
    private TestUtils() {
    }

    public static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    public static <T> T await(Uni<T> operation) throws Exception {
        return await(operation.subscribeAsCompletionStage());
    }
}
