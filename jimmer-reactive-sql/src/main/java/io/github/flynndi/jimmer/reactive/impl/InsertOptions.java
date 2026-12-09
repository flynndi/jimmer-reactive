package io.github.flynndi.jimmer.reactive.impl;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ManyToOne;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.jspecify.annotations.Nullable;

/** The supported options of a single reactive save command. */
record InsertOptions(SaveMode mode, AssociatedSaveMode associatedMode, boolean transactionRequired) {

    /** Validate the entire graph before the first write. Only a new parent needs its own insert. */
    @Nullable ImmutableProp parent(ImmutableSpi entity) {
        if (mode != SaveMode.INSERT_ONLY) {
            throw new UnsupportedOperationException("Reactive saves require INSERT_ONLY");
        }
        ImmutableProp prop = association(entity);
        if (prop == null) {
            return null;
        }
        ImmutableSpi target = (ImmutableSpi) entity.__get(prop.getId());
        if (target == null || ImmutableObjects.isIdOnly(target)) {
            return null;
        }
        if (target.__isLoaded(target.__type().getIdProp().getId())) {
            throw new UnsupportedOperationException("Cannot update an existing parent: " + prop);
        }
        if (associatedMode != AssociatedSaveMode.APPEND) {
            throw new UnsupportedOperationException("A new parent requires APPEND: " + prop);
        }
        if (association(target) != null) {
            throw new UnsupportedOperationException("Nested parent inserts are not supported: " + prop);
        }
        return prop;
    }

    private static @Nullable ImmutableProp association(ImmutableSpi entity) {
        ImmutableProp found = null;
        for (ImmutableProp prop : entity.__type().getProps().values()) {
            if (!prop.isAssociation(TargetLevel.ENTITY) || !entity.__isLoaded(prop.getId())) {
                continue;
            }
            if (found != null || prop.getPrimaryAnnotationType() != ManyToOne.class ||
                    prop.isRemote() || !prop.isColumnDefinition()) {
                throw new UnsupportedOperationException("Unsupported insert association: " + prop);
            }
            found = prop;
        }
        return found;
    }
}
