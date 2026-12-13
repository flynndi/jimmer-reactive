// Jimmer Reactive: Adapt TriggersImpl's entity, foreign-key and middle-table notifications.
package io.github.flynndi.jimmer.reactive.impl;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.event.AssociationEvent;
import org.babyfish.jimmer.sql.event.AssociationListener;
import org.babyfish.jimmer.sql.event.DatabaseEvent;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.event.EntityListener;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveTriggers;

final class ReactiveTriggersImpl implements ReactiveTriggers {

    private record Registration<K, L>(K key, L listener) {
    }

    private final boolean transaction;
    private final @Nullable ReactiveConnectionManager manager;
    private final List<Registration<ImmutableType, EntityListener<?>>> entities;
    private final List<Registration<ImmutableProp, AssociationListener>> associations;
    private final @Nullable BiConsumer<ImmutableProp, Object> cacheKeys;

    ReactiveTriggersImpl(boolean transaction) {
        this.transaction = transaction;
        manager = null;
        entities = new CopyOnWriteArrayList<>();
        associations = new CopyOnWriteArrayList<>();
        cacheKeys = null;
    }

    // Share listener registrations, never the transaction scope or a mutation's cache collector.
    ReactiveTriggersImpl(ReactiveTriggersImpl source, BiConsumer<ImmutableProp, Object> cacheKeys) {
        this(source, source.manager, cacheKeys);
    }

    ReactiveTriggersImpl(ReactiveTriggersImpl source, @Nullable ReactiveConnectionManager manager,
            @Nullable BiConsumer<ImmutableProp, Object> cacheKeys) {
        transaction = source.transaction;
        this.manager = manager;
        entities = source.entities;
        associations = source.associations;
        this.cacheKeys = cacheKeys;
    }

    @Override
    public boolean isTransaction() {
        return transaction;
    }

    @Override
    public void addEntityListener(ImmutableType type, EntityListener<?> listener) {
        if (listener != null)
            entities.add(new Registration<>(type, listener));
    }

    @Override
    public void removeEntityListener(ImmutableType type, EntityListener<?> listener) {
        if (listener != null)
            entities.remove(new Registration<>(type, listener));
    }

    @Override
    public void addEntityListener(EntityListener<?> listener) {
        addEntityListener((ImmutableType) null, listener);
    }

    @Override
    public void removeEntityListener(EntityListener<?> listener) {
        removeEntityListener((ImmutableType) null, listener);
    }

    @Override
    public void addAssociationListener(ImmutableProp prop, AssociationListener listener) {
        if (listener != null)
            associations.add(new Registration<>(prop, listener));
    }

    @Override
    public void removeAssociationListener(ImmutableProp prop, AssociationListener listener) {
        if (listener != null)
            associations.remove(new Registration<>(prop, listener));
    }

    @Override
    public void addAssociationListener(AssociationListener listener) {
        addAssociationListener((ImmutableProp) null, listener);
    }

    @Override
    public void removeAssociationListener(AssociationListener listener) {
        removeAssociationListener((ImmutableProp) null, listener);
    }

    boolean hasEntityListeners(ImmutableType type) {
        for (var registration : entities) {
            if (registration.key == null || registration.key.isAssignableFrom(type))
                return true;
        }
        return !associations.isEmpty() && type.getSelectableReferenceProps().values().stream()
                .anyMatch(this::hasAssociationListeners);
    }

    boolean hasAssociationListeners(ImmutableProp prop) {
        for (var registration : associations) {
            if (registration.key == null || registration.key.equals(prop) ||
                    registration.key.equals(prop.getOpposite()))
                return true;
        }
        return false;
    }

    @Override
    @SuppressWarnings("unchecked")
    public void fireEntityTableChange(Object oldRow, Object newRow, Object reason) {
        if (oldRow == null && newRow == null)
            return;
        var event = new EntityEvent<>((ImmutableSpi) oldRow, (ImmutableSpi) newRow, reason);
        if (cacheKeys != null)
            cacheKeys.accept(event.getImmutableType().getIdProp(), event.getId());
        if (transaction && event.getType() == EntityEvent.Type.UPDATE &&
                event.getImmutableType().getSelectableProps().values().stream().noneMatch(event::isChanged))
            return;
        var delivery = new Delivery();
        for (var registration : entities) {
            if (registration.key == null || event.getAffectedTypes().stream().anyMatch(registration.key::isAssignableFrom)) {
                delivery.notify((EntityListener<ImmutableSpi>) registration.listener, event, EntityListener::onChange);
            }
        }
        if (cacheKeys != null || !associations.isEmpty()) {
            for (var prop : event.getImmutableType().getSelectableReferenceProps().values()) {
                var changed = event.getChangedRef(prop);
                if (changed != null) {
                    var ids = changed.toIdRef();
                    var child = event.getId();
                    var oldFk = ids.getOldValue();
                    var newFk = ids.getNewValue();
                    delivery.association(prop, child, oldFk, newFk, reason);
                    var inverse = prop.getOpposite();
                    if (inverse != null) {
                        if (oldFk != null)
                            delivery.association(inverse, oldFk, child, null, reason);
                        if (newFk != null)
                            delivery.association(inverse, newFk, null, child, reason);
                    }
                }
            }
        }
        delivery.finish();
    }

    @Override
    public void fireMiddleTableDelete(ImmutableProp prop, Object sourceId, Object targetId, Object reason) {
        middleTable(prop, sourceId, targetId, reason, false);
    }

    @Override
    public void fireMiddleTableInsert(ImmutableProp prop, Object sourceId, Object targetId, Object reason) {
        middleTable(prop, sourceId, targetId, reason, true);
    }

    private void middleTable(ImmutableProp prop, Object source, Object target, Object reason, boolean insert) {
        if (prop.getMappedBy() != null) {
            middleTable(prop.getMappedBy(), target, source, reason, insert);
            return;
        }
        var delivery = new Delivery();
        delivery.association(prop, source, insert ? null : target, insert ? target : null, reason);
        if (prop.getOpposite() != null) {
            delivery.association(prop.getOpposite(), target, insert ? null : source, insert ? source : null, reason);
        }
        delivery.finish();
    }

    // Finish all notifications for one change before propagating the first listener failure.
    private final class Delivery {
        private Throwable failure;

        void association(ImmutableProp prop, Object source, Object oldId, Object newId, Object reason) {
            if (cacheKeys != null)
                cacheKeys.accept(prop, source);
            AssociationEvent event = null;
            for (var registration : associations) {
                if (registration.key == null || registration.key.equals(prop)) {
                    if (event == null)
                        event = new AssociationEvent(prop, source, oldId, newId, reason);
                    notify(registration.listener, event, AssociationListener::onChange);
                }
            }
        }

        <L, E extends DatabaseEvent> void notify(L listener, E event, BiConsumer<L, E> callback) {
            try {
                if (manager != null && listener instanceof ReactiveStatements.ScopedListener scoped) {
                    scoped.onChange(manager, event);
                } else {
                    callback.accept(listener, event);
                }
            } catch (RuntimeException | Error ex) {
                if (failure == null)
                    failure = ex;
            }
        }

        void finish() {
            if (failure instanceof RuntimeException ex)
                throw ex;
            if (failure instanceof Error ex)
                throw ex;
        }
    }
}
