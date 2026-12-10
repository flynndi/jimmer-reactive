package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveTriggers;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.event.EntityListener;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

final class ReactiveTriggersImpl implements ReactiveTriggers {

    private record Registration(ImmutableType type, EntityListener<?> listener) {}

    private final CopyOnWriteArrayList<Registration> registrations = new CopyOnWriteArrayList<>();

    @Override
    public <E> void addEntityListener(Class<E> entityType, EntityListener<E> listener) {
        if (listener != null) {
            registrations.add(new Registration(ImmutableType.get(entityType), listener));
        }
    }

    @Override
    public <E> void removeEntityListener(Class<E> entityType, EntityListener<E> listener) {
        if (listener != null) {
            registrations.remove(new Registration(ImmutableType.get(entityType), listener));
        }
    }

    @SuppressWarnings("unchecked")
    List<EntityListener<ImmutableSpi>> listeners(ImmutableType type) {
        if (registrations.isEmpty()) {
            return List.of();
        }
        return registrations.stream()
                .filter(registration -> registration.type().isAssignableFrom(type))
                .map(registration -> (EntityListener<ImmutableSpi>) registration.listener())
                .toList();
    }
}
