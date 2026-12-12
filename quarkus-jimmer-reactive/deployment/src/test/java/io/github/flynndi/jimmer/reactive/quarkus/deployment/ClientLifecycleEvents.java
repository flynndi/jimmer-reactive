package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/** Kept outside the application archive so the test can inspect destruction after undeploy. */
public final class ClientLifecycleEvents {
    public static final AtomicInteger created = new AtomicInteger();
    public static final List<Integer> released = new CopyOnWriteArrayList<>();
    public static final AtomicInteger sharedReleased = new AtomicInteger();
}
