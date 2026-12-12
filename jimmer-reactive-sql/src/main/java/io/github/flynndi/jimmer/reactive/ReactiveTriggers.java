// Jimmer Reactive: Adapt Triggers to deliver changes without a JDBC connection.
package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.TypedProp;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.event.AssociationListener;
import org.babyfish.jimmer.sql.event.EntityListener;

/**
 * Listeners for one source of changes. Transaction events run before commit.
 * Callbacks run on the delivering thread and must not block.
 */
public interface ReactiveTriggers {

    @SuppressWarnings("unchecked")
    default <E> void addEntityListener(Class<E> entityType, EntityListener<E> listener) {
        addEntityListener(ImmutableType.get(entityType), (EntityListener<ImmutableSpi>) listener);
    }

    @SuppressWarnings("unchecked")
    default <E> void removeEntityListener(Class<E> entityType, EntityListener<E> listener) {
        removeEntityListener(ImmutableType.get(entityType), (EntityListener<ImmutableSpi>) listener);
    }

    void addEntityListener(ImmutableType immutableType, EntityListener<?> listener);

    void removeEntityListener(ImmutableType immutableType, EntityListener<?> listener);

    void addEntityListener(EntityListener<?> listener);

    void removeEntityListener(EntityListener<?> listener);

    default void addAssociationListener(TypedProp<?, ?> prop, AssociationListener listener) {
        addAssociationListener(prop.unwrap(), listener);
    }

    default void removeAssociationListener(TypedProp<?, ?> prop, AssociationListener listener) {
        removeAssociationListener(prop.unwrap(), listener);
    }

    void addAssociationListener(ImmutableProp prop, AssociationListener listener);

    void removeAssociationListener(ImmutableProp prop, AssociationListener listener);

    void addAssociationListener(AssociationListener listener);

    void removeAssociationListener(AssociationListener listener);

    void fireEntityTableChange(Object oldRow, Object newRow, Object reason);

    void fireMiddleTableDelete(ImmutableProp prop, Object sourceId, Object targetId, Object reason);

    void fireMiddleTableInsert(ImmutableProp prop, Object sourceId, Object targetId, Object reason);

    boolean isTransaction();
}
