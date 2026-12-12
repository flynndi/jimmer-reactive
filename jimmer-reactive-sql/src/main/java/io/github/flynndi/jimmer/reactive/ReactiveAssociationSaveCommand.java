// Jimmer Reactive: Keep AssociationSaveCommand options and execute on the reactive client.
package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.lang.NewChain;
import org.jspecify.annotations.Nullable;

/** Immutable command. Passing null restores the corresponding setting from ReactiveAssociations. */
public interface ReactiveAssociationSaveCommand extends ReactiveExecutable<Integer> {

    @NewChain
    ReactiveAssociationSaveCommand ignoreConflict(@Nullable Boolean ignoreConflict);

    @NewChain
    ReactiveAssociationSaveCommand deleteUnnecessary(@Nullable Boolean deleteUnnecessary);
}
