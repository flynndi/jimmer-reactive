// Jimmer Reactive: Keep filter event data independent of a JDBC connection.
package org.babyfish.jimmer.sql.event;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TypedProp;
import org.jetbrains.annotations.Nullable;

public interface DatabaseEvent {

    /**
     * Is the value of specified property changed.
     *
     * @param prop The specified property
     * @return Is the value of specified property changed
     *         <ul>
     *         <li>If the current event is {@link EntityEvent},
     *         returns whether the declaring type of specified property
     *         is assignable from the entity type of current event object
     *         and whether the value of specified property is changed.</li>
     *         <li>If the current event is {@link AssociationEvent}
     *         returns whether the specified property is {@link AssociationEvent#getImmutableProp()}</li>
     *         </ul>
     */
    boolean isChanged(ImmutableProp prop);

    /**
     * Is the value of specified property changed
     *
     * @param prop The specified property
     * @return Is the value of specified property changed
     *         <ul>
     *         <li>If the current event is {@link EntityEvent},
     *         returns whether the declaring type of specified property
     *         is assignable from the entity type of current event object
     *         and whether the value of specified property is changed.</li>
     *         <li>If the current event is {@link AssociationEvent}
     *         returns whether the specified property is {@link AssociationEvent#getImmutableProp()}</li>
     *         </ul>
     */
    boolean isChanged(TypedProp<?, ?> prop);

    @Nullable
    Object getReason();

    boolean isEvict();
}
