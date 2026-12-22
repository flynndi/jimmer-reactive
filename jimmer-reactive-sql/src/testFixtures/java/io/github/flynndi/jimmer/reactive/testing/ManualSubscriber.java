package io.github.flynndi.jimmer.reactive.testing;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** A test thread controls demand. Driver callbacks only record signals and wake the test. */
public final class ManualSubscriber<T> implements Flow.Subscriber<T> {

    private final List<T> items = new ArrayList<>();
    private final List<String> events = new ArrayList<>();
    private Flow.Subscription subscription;
    private Throwable failure;
    private int terminals;
    private long requested;

    @Override
    public synchronized void onSubscribe(Flow.Subscription subscription) {
        this.subscription = subscription;
        events.add("subscribe");
        notifyAll();
    }

    @Override
    public synchronized void onNext(T item) {
        items.add(item);
        events.add("next");
        notifyAll();
    }

    @Override
    public synchronized void onError(Throwable error) {
        failure = error;
        end("error");
    }

    @Override
    public synchronized void onComplete() {
        end("complete");
    }

    private void end(String event) {
        terminals++;
        events.add(event);
        notifyAll();
    }

    public void request(long n) throws InterruptedException {
        control("request " + n, n).request(n);
    }

    public void cancel() throws InterruptedException {
        control("cancel", 0).cancel();
    }

    private synchronized Flow.Subscription control(String event, long n) throws InterruptedException {
        await(() -> subscription != null, Duration.ofSeconds(10));
        events.add(event);
        requested = n > Long.MAX_VALUE - requested ? Long.MAX_VALUE : requested + n;
        return subscription;
    }

    public synchronized List<T> awaitItems(int count, Duration timeout) throws InterruptedException {
        await(() -> items.size() >= count, timeout);
        return List.copyOf(items);
    }

    public synchronized void awaitTerminal(Duration timeout) throws InterruptedException {
        await(() -> terminals > 0, timeout);
    }

    public synchronized int itemCount() {
        return items.size();
    }

    private void await(BooleanSupplier ready, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!ready.getAsBoolean()) {
            long remaining = deadline - System.nanoTime();
            if (terminals != 0 || remaining <= 0)
                throw new AssertionError("requested=" + requested + ", items=" + items + ", events=" + events, failure);
            TimeUnit.NANOSECONDS.timedWait(this, remaining);
        }
    }

    public synchronized List<String> events() {
        return List.copyOf(events);
    }

    public synchronized long requested() {
        return requested;
    }

    public synchronized Throwable failure() {
        return failure;
    }

    public synchronized int terminals() {
        return terminals;
    }
}
