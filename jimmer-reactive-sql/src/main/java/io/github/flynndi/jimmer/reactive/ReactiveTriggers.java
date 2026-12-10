package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.sql.event.EntityListener;

/**
 * Entity listeners for direct updates in a caller-managed transaction.
 * Each changed row is delivered before commit, on the thread completing the operation.
 * Listeners must finish their work without blocking that thread.
 */
public interface ReactiveTriggers {

    <E> void addEntityListener(Class<E> entityType, EntityListener<E> listener);

    <E> void removeEntityListener(Class<E> entityType, EntityListener<E> listener);
}
