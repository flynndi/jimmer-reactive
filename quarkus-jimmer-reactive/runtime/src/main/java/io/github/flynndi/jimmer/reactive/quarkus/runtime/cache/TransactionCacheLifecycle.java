package io.github.flynndi.jimmer.reactive.quarkus.runtime.cache;

import io.quarkus.arc.InjectableInstance;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import jakarta.annotation.Priority;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Any;
import jakarta.inject.Singleton;
import jakarta.interceptor.Interceptor;

import java.util.ArrayList;
import java.util.List;

@Singleton
public class TransactionCacheLifecycle {
    private final List<ReactiveCacheFlusherImpl> started = new ArrayList<>();

    void start(@Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE) StartupEvent event,
               @Any InjectableInstance<ReactiveCacheFlusherImpl> flushers) {
        for (var handle : flushers.handles()) {
            if (handle.getBean().isActive()) {
                var flusher = handle.get();
                // Startup runs on the lifecycle thread. Commit the table creation before serving requests.
                flusher.start().await();
                started.add(flusher);
            }
        }
    }

    void stop(@Observes ShutdownEvent event) {
        started.forEach(ReactiveCacheFlusherImpl::stop);
    }
}
