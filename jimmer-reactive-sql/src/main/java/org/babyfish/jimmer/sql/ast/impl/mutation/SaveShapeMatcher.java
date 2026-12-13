// Jimmer Reactive: Project completed save results in an isolated draft with caller-supplied association visibility.
package org.babyfish.jimmer.sql.ast.impl.mutation;

import java.util.List;
import java.util.function.Predicate;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.meta.EmbeddedLevel;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.PropId;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherImplementor;
import org.jspecify.annotations.Nullable;

/** The in-memory matching and trimming part of Jimmer's save Fetcher processing. */
public final class SaveShapeMatcher {

    private SaveShapeMatcher() {
    }

    /** Select eligible columns with Jimmer's Fetcher analysis. The write plan resolves known assignments. */
    public static List<ImmutableProp> returningProps(Fetcher<?> fetcher, boolean defaultsOnly) {
        var analysis = SaveFetcherAnalysis.of(fetcher, fetcher.getImmutableType());
        if (!analysis.isScalarOnly())
            return List.of();
        return defaultsOnly ? analysis.getDatabaseDefaultProps() : analysis.getReturningProps();
    }

    /** Return null when the requested shape needs a database lookup. */
    public static <E> @Nullable E project(E saved, Fetcher<E> fetcher, Predicate<Field> associationComplete) {
        return Internal.requiresNewDraftContext(ctx -> {
            DraftSpi draft = ctx.toDraftObject(saved);
            return matches(draft, fetcher, associationComplete) ? ctx.resolveObject(saved) : null;
        });
    }

    private static boolean matches(DraftSpi draft, Fetcher<?> fetcher, Predicate<Field> associationComplete) {
        if (!((FetcherImplementor<?>) fetcher).__getTypeBranchFetcherMap().isEmpty()) {
            return false;
        }
        for (Field field : fetcher.getFieldMap().values()) {
            ImmutableProp prop = field.getProp();
            PropId propId = prop.getId();
            if (!draft.__isLoaded(propId)) {
                return false;
            }
            if (prop.isAssociation(TargetLevel.ENTITY) && !associationComplete.test(field)) {
                return false;
            }
            Fetcher<?> childFetcher = field.getChildFetcher();
            if (childFetcher == null) {
                // An implicit ID-view dependency has no child Fetcher. A richer hidden
                // reference cannot be returned as though it had been fetched ID-only.
                if (prop.isAssociation(TargetLevel.ENTITY) || prop.isEmbedded(EmbeddedLevel.SCALAR)) {
                    Object value = draft.__get(propId);
                    if (value != null && !(prop.isReference(TargetLevel.ENTITY) && ImmutableObjects.isIdOnly(value))) {
                        return false;
                    }
                }
            } else {
                Object associatedValue = draft.__get(propId);
                if (prop.isReferenceList(TargetLevel.ENTITY)) {
                    for (Object item : (List<?>) associatedValue) {
                        if (!matches((DraftSpi) item, childFetcher, associationComplete)) {
                            return false;
                        }
                    }
                } else if (associatedValue != null && !matches((DraftSpi) associatedValue, childFetcher, associationComplete)) {
                    return false;
                }
            }
        }
        trim(draft, fetcher);
        return true;
    }

    private static void trim(DraftSpi draft, Fetcher<?> fetcher) {
        for (ImmutableProp prop : draft.__type().getProps().values()) {
            PropId propId = prop.getId();
            if (!draft.__isLoaded(propId)) {
                continue;
            }
            Field field = fetcher.getFieldMap().get(prop.getName());
            if (field == null) {
                if (!prop.isView()) {
                    draft.__unload(propId);
                } else {
                    draft.__show(propId, false);
                }
            } else {
                draft.__show(propId, !field.isImplicit());
            }
        }
    }
}
