// Jimmer Reactive: Adapt PreHandler's short-reference checks to a synchronous, pre-planning draft scope.
package io.github.flynndi.jimmer.reactive.impl;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.meta.KeyMatcher;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.DraftPreProcessor;
import org.babyfish.jimmer.sql.ManyToOne;
import org.babyfish.jimmer.sql.OneToMany;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

final class SavePreProcessors {

    private SavePreProcessors() {
    }

    static <E> List<E> process(ReactiveJSqlClientImplementor client, List<E> roots, ReactiveSaveOptions options) {
        if (!client.hasDraftPreProcessors() || roots.isEmpty()) {
            return roots;
        }
        return Internal.requiresNewDraftContext(ctx -> {
            Set<DraftSpi> seen = Collections.newSetFromMap(new IdentityHashMap<>());
            for (E root : roots) {
                DraftSpi draft = ctx.toDraftObject(root);
                if (!seen.add(draft)) {
                    continue;
                }
                apply(client, draft);
                // Visit only the direct associations supported by parent and child insert plans.
                for (var prop : draft.__type().getProps().values()) {
                    if (!prop.isAssociation(TargetLevel.ENTITY) || prop.isRemote() || !draft.__isLoaded(prop.getId())) {
                        continue;
                    }
                    if (prop.getPrimaryAnnotationType() == ManyToOne.class &&
                            options.mode() == SaveMode.INSERT_ONLY && options.associatedMode() == AssociatedSaveMode.APPEND) {
                        associated(client, (DraftSpi) draft.__get(prop.getId()), seen);
                    } else if (prop.getPrimaryAnnotationType() == OneToMany.class) {
                        for (Object child : (List<?>) draft.__get(prop.getId())) {
                            associated(client, (DraftSpi) child, seen);
                        }
                    }
                }
            }
            return ctx.resolveList(roots);
        });
    }

    private static void associated(ReactiveJSqlClientImplementor client, @Nullable DraftSpi target, Set<DraftSpi> seen) {
        // ID-only targets supply an existing FK. Key-only targets are writes with Jimmer's default options.
        if (target != null && seen.add(target) && !ImmutableObjects.isIdOnly(target)) {
            apply(client, target);
        }
    }

    @SuppressWarnings("unchecked")
    private static void apply(ReactiveJSqlClientImplementor client, DraftSpi draft) {
        var processor = (DraftPreProcessor<DraftSpi>) client.getDraftPreProcessor(draft.__type());
        if (processor != null && !(processor.ignoreIdOnly() && ImmutableObjects.isIdOnly(draft))) {
            processor.beforeSave(draft);
        }
    }

    static boolean isKeyOnly(ImmutableSpi entity, KeyMatcher.@Nullable Group group) {
        if (group == null || group.getProps().isEmpty()) {
            return false;
        }
        for (var prop : entity.__type().getProps().values()) {
            if (!prop.isColumnDefinition()) {
                continue;
            }
            boolean loaded = entity.__isLoaded(prop.getId());
            if (loaded && prop.isReference(TargetLevel.PERSISTENT) &&
                    entity.__get(prop.getId()) instanceof ImmutableSpi target) {
                loaded = target.__isLoaded(target.__type().getIdProp().getId());
            }
            if (loaded != group.getProps().contains(prop)) {
                return false;
            }
        }
        return true;
    }
}
