package io.github.flynndi.jimmer.reactive.quarkus.runtime.cache;

import java.util.ArrayList;
import java.util.List;

import jakarta.annotation.Priority;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Any;
import jakarta.inject.Singleton;
import jakarta.interceptor.Interceptor;

import io.quarkus.arc.InjectableInstance;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;

@Singleton
public class TransactionCacheLifecycle {
    private final List<ReactiveCacheFlusherImpl> started = new ArrayList<>();

    void start(@Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE) StartupEvent event,
            @Any InjectableInstance<ReactiveCacheFlusherImpl> flushers) {
        // Validate every active client before creating the first log table or scheduling a timer.
        var active = new ArrayList<ReactiveCacheFlusherImpl>();
        for (var handle : flushers.handles()) {
            if (handle.getBean().isActive()) {
                var flusher = handle.get();
                flusher.validate();
                active.add(flusher);
            }
        }
        for (var flusher : active) {
            flusher.verify().await();
        }
        for (var flusher : active) {
            flusher.start().await();
            started.add(flusher);
        }
    }

    void stop(@Observes ShutdownEvent event) {
        started.forEach(ReactiveCacheFlusherImpl::stop);
    }
}
