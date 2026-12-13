package io.github.flynndi.jimmer.reactive.quarkus.runtime.event;

import java.util.List;

import jakarta.enterprise.event.Event;

import org.babyfish.jimmer.sql.event.AssociationEvent;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.event.TriggerType;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;

import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.SqlClientBeans;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveInitializer;
import io.quarkus.runtime.types.ParameterizedTypeImpl;

/** Bridges Jimmer triggers to synchronous CDI observers for one managed data source. */
public final class QuarkusEventDispatcher {

    private QuarkusEventDispatcher() {
    }

    @SuppressWarnings("deprecation")
    public static ReactiveInitializer initializer(SqlClientBeans beans) {
        return client -> {
            var sources = client.getTriggerType() == TriggerType.BOTH
                    ? List.of(client.getTriggers(), client.getTriggers(true))
                    : List.of(client.getTriggers());
            var entities = ((ReactiveJSqlClientImplementor) client).getEntityManager();
            for (var type : entities.getAllTypes(null)) {
                if (!type.isEntity())
                    continue;
                // A concrete payload preserves both EntityEvent<Book> and wildcard observer delivery.
                Event<EntityEvent<?>> publisher = beans
                        .event(new ParameterizedTypeImpl(EntityEvent.class, type.getJavaClass()));
                if (publisher != null) {
                    sources.forEach(source -> source.addEntityListener(type, event -> {
                        // Jimmer notifies base types too. Publish once with the concrete CDI payload.
                        if (event.getImmutableType() == type)
                            publisher.fire(event);
                    }));
                }
            }
            Event<AssociationEvent> associations = beans.event(AssociationEvent.class);
            if (associations != null) {
                sources.forEach(source -> source.addAssociationListener(associations::fire));
            }
        };
    }
}
