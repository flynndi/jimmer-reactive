package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import java.util.ArrayList;
import java.util.List;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.event.AssociationEvent;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.event.TriggerType;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationEvent;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.PayloadApplicationEvent;
import org.springframework.context.event.ContextRefreshedEvent;
import org.springframework.context.event.GenericApplicationListenerAdapter;
import org.springframework.context.support.AbstractApplicationContext;
import org.springframework.core.ResolvableType;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.impl.ReactiveStatements;
import io.github.flynndi.jimmer.reactive.spring.transaction.SpringConnectionManager;

/** Match concrete Jimmer payloads after Spring has registered its annotated event listeners. */
final class SpringEventDispatcher {

    private SpringEventDispatcher() {
    }

    static void register(ConfigurableApplicationContext context, ReactiveJSqlClient client) {
        if (context.isRunning()) {
            bind(context, client);
        } else {
            context.addApplicationListener(event -> {
                if (event instanceof ContextRefreshedEvent && event.getSource() == context)
                    bind(context, client);
            });
        }
    }

    @SuppressWarnings("deprecation")
    private static void bind(ApplicationContext context, ReactiveJSqlClient client) {
        // Generic Boot infrastructure listeners must not force snapshots or a transaction on every write.
        var listeners = new ArrayList<GenericApplicationListenerAdapter>();
        for (var current = context; current != null; current = current.getParent()) {
            if (current instanceof AbstractApplicationContext app) {
                for (var listener : app.getApplicationListeners()) {
                    var adapter = new GenericApplicationListenerAdapter(listener);
                    if (!adapter.supportsEventType(ResolvableType.forClass(ApplicationEvent.class)))
                        listeners.add(adapter);
                }
            }
        }
        var sources = client.getTriggerType() == TriggerType.BOTH ? List.of(client.getTriggers(), client.getTriggers(true))
                : List.of(client.getTriggers());
        for (var type : ((ReactiveJSqlClientImplementor) client).getEntityManager().getAllTypes(null)) {
            if (!type.isEntity())
                continue;
            var payload = ResolvableType.forClassWithGenerics(EntityEvent.class, type.getJavaClass());
            var listener = listener(context, listeners, payload, type);
            if (listener != null)
                sources.forEach(source -> source.addEntityListener(type, listener));
        }
        var associations = listener(context, listeners, ResolvableType.forClass(AssociationEvent.class), null);
        if (associations != null)
            sources.forEach(source -> source.addAssociationListener(associations));
    }

    private static ReactiveStatements.@Nullable ScopedListener listener(
            ApplicationContext context, List<GenericApplicationListenerAdapter> listeners,
            ResolvableType payload, @Nullable ImmutableType type) {
        var event = ResolvableType.forClassWithGenerics(PayloadApplicationEvent.class, payload);
        if (listeners.stream().noneMatch(it -> it.supportsEventType(event)))
            return null;
        return (manager, change) -> {
            // Jimmer also notifies listeners registered on supertypes. Publish the concrete event once.
            if (change instanceof EntityEvent<?> entity && entity.getImmutableType() != type)
                return;
            var transaction = manager instanceof SpringConnectionManager spring ? spring.transactionContext() : null;
            context.publishEvent(new PayloadApplicationEvent<>(transaction != null ? transaction : context, change, payload));
        };
    }
}
