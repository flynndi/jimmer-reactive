package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ManyToOne;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.runtime.MutationPath;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import java.util.Arrays;
import java.util.Objects;

/** Options shared by single-entity and batch save commands. */
record ReactiveSaveOptions(SaveMode mode, AssociatedSaveMode associatedMode, boolean transactionRequired,
                           boolean constraintViolationTranslatable, boolean typeChangeAllowed,
                           boolean saveReturningEnabled, boolean saveResultReadsAllProperties,
                           @Nullable ReactiveExceptionTranslator<Exception> exceptionTranslator) {

    ReactiveSaveOptions {
        Objects.requireNonNull(mode, "mode");
        Objects.requireNonNull(associatedMode, "associatedMode");
    }

    static ReactiveSaveOptions defaults(ReactiveJSqlClientImplementor client) {
        return new ReactiveSaveOptions(SaveMode.UPSERT, AssociatedSaveMode.REPLACE,
                client.isMutationTransactionRequired(), client.isConstraintViolationTranslatable(),
                client.isDefaultTypeChangeAllowed(), client.isDefaultSaveReturningEnabled(),
                client.isDefaultSaveResultReadsAllProperties(), client.getExceptionTranslator());
    }

    static void validateEntityListeners(ReactiveJSqlClientImplementor client, ImmutableType type) {
        if (!client.getEntityListeners(type).isEmpty()) {
            throw new UnsupportedOperationException("Entity listeners for " + type + " currently support direct UPDATE only");
        }
    }

    ReactiveSaveOptions withMode(SaveMode mode) {
        return new ReactiveSaveOptions(mode, associatedMode, transactionRequired, constraintViolationTranslatable,
                typeChangeAllowed, saveReturningEnabled, saveResultReadsAllProperties, exceptionTranslator);
    }

    ReactiveSaveOptions withAssociatedMode(AssociatedSaveMode mode) {
        return new ReactiveSaveOptions(this.mode, mode, transactionRequired, constraintViolationTranslatable,
                typeChangeAllowed, saveReturningEnabled, saveResultReadsAllProperties, exceptionTranslator);
    }

    ReactiveSaveOptions withTransactionRequired(boolean required) {
        return new ReactiveSaveOptions(mode, associatedMode, required, constraintViolationTranslatable,
                typeChangeAllowed, saveReturningEnabled, saveResultReadsAllProperties, exceptionTranslator);
    }

    ReactiveSaveOptions withConstraintViolationTranslatable(boolean enabled) {
        return new ReactiveSaveOptions(mode, associatedMode, transactionRequired, enabled,
                typeChangeAllowed, saveReturningEnabled, saveResultReadsAllProperties, exceptionTranslator);
    }

    ReactiveSaveOptions withTypeChangeAllowed(boolean allowed) {
        return new ReactiveSaveOptions(mode, associatedMode, transactionRequired, constraintViolationTranslatable,
                allowed, saveReturningEnabled, saveResultReadsAllProperties, exceptionTranslator);
    }

    ReactiveSaveOptions withSaveReturningEnabled(boolean enabled) {
        return new ReactiveSaveOptions(mode, associatedMode, transactionRequired, constraintViolationTranslatable,
                typeChangeAllowed, enabled, saveResultReadsAllProperties, exceptionTranslator);
    }

    ReactiveSaveOptions withSaveResultReadsAllProperties(boolean readsAllProperties) {
        return new ReactiveSaveOptions(mode, associatedMode, transactionRequired, constraintViolationTranslatable,
                typeChangeAllowed, saveReturningEnabled, readsAllProperties, exceptionTranslator);
    }

    ReactiveSaveOptions withExceptionTranslator(ReactiveExceptionTranslator<?> translator) {
        var combined = ReactiveExceptionTranslator.of(Arrays.asList(exceptionTranslator, translator));
        return new ReactiveSaveOptions(mode, associatedMode, transactionRequired, constraintViolationTranslatable,
                typeChangeAllowed, saveReturningEnabled, saveResultReadsAllProperties, combined);
    }

    /** Validate the entire graph before the first write. Only a new parent needs its own insert. */
    @Nullable ImmutableProp parent(ImmutableSpi entity) {
        var path = MutationPath.root(entity.__type());
        ImmutableProp prop = association(entity, path);
        if (prop == null) {
            return null;
        }
        ImmutableSpi target = (ImmutableSpi) entity.__get(prop.getId());
        if (target.__isLoaded(target.__type().getIdProp().getId())) {
            throw new UnsupportedOperationException("Cannot update an existing parent: " + prop);
        }
        if (mode != SaveMode.INSERT_ONLY || associatedMode != AssociatedSaveMode.APPEND) {
            throw new UnsupportedOperationException("A new parent requires INSERT_ONLY and APPEND: " + prop);
        }
        if (association(target, path.to(prop)) != null) {
            throw new UnsupportedOperationException("Nested parent inserts are not supported: " + prop);
        }
        return prop;
    }

    private static @Nullable ImmutableProp association(ImmutableSpi entity, MutationPath path) {
        ImmutableProp found = null;
        for (ImmutableProp prop : entity.__type().getProps().values()) {
            if (!prop.isAssociation(TargetLevel.ENTITY) || !entity.__isLoaded(prop.getId())) {
                continue;
            }
            if (prop.getPrimaryAnnotationType() != ManyToOne.class ||
                    prop.isRemote() || !prop.isColumnDefinition()) {
                throw new UnsupportedOperationException("Unsupported insert association: " + prop);
            }
            var target = (ImmutableSpi) entity.__get(prop.getId());
            if (target == null && (!prop.isNullable() || prop.isInputNotNull())) {
                throw new SaveException.NullTarget(path.to(prop), "The association " + prop + " requires a non-null input");
            }
            if (target != null && !ImmutableObjects.isIdOnly(target)) {
                if (found != null) {
                    throw new UnsupportedOperationException("Only one new many-to-one parent can be inserted");
                }
                found = prop;
            }
        }
        return found;
    }
}
