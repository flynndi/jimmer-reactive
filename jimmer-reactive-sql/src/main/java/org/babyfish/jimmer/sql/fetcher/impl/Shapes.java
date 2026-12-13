// Jimmer Reactive: Project partial cache entries before asynchronous association loading and View conversion.
package org.babyfish.jimmer.sql.fetcher.impl;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.PropId;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.jspecify.annotations.Nullable;

public final class Shapes {

    private Shapes() {
    }

    /** A missing SQL column requires a new read. Association lists and resolvers are filled separately. */
    public static Function<Object, @Nullable Object> projector(Fetcher<?> fetcher) {
        var type = fetcher.getImmutableType();
        var props = type.getObjectCacheProps();
        var fields = fetcher.getFieldMap();
        List<PropId> required = new ArrayList<>();
        List<PropId> unloadPropIds = new ArrayList<>();
        List<PropId> hidePropIds = new ArrayList<>();
        List<PropId> showPropIds = new ArrayList<>();
        for (ImmutableProp prop : type.getProps().values()) {
            Field field = fields.get(prop.getName());
            // Readers also set visibility for implicit collection and resolver dependencies.
            if (field == null && !isAvailableInObjectCache(prop, props) && prop.getDependencies().isEmpty()) {
                continue;
            }
            if (field == null) {
                if (prop.isView() || !prop.getDependencies().isEmpty()) {
                    hidePropIds.add(prop.getId());
                } else {
                    unloadPropIds.add(prop.getId());
                }
            } else {
                if (props.containsKey(prop.getName()))
                    required.add(prop.getId());
                if (field.isImplicit())
                    hidePropIds.add(prop.getId());
                else
                    showPropIds.add(prop.getId());
            }
        }
        var shape = new Shape(unloadPropIds, hidePropIds, showPropIds);
        return value -> {
            var spi = (ImmutableSpi) value;
            if (spi.__type() != type)
                return null;
            for (var id : required) {
                if (!spi.__isLoaded(id))
                    return null;
            }
            return Internal.requiresNewDraftContext(ctx -> {
                shape.apply(ctx.toDraftObject(spi));
                return ctx.resolveObject(spi);
            });
        };
    }

    private static boolean isAvailableInObjectCache(
            ImmutableProp prop,
            Map<String, ImmutableProp> objectCachePropMap) {
        if (objectCachePropMap.containsKey(prop.getName())) {
            return true;
        }
        ImmutableProp idViewBaseProp = prop.getIdViewBaseProp();
        return idViewBaseProp != null && objectCachePropMap.containsKey(idViewBaseProp.getName());
    }

    private record Shape(List<PropId> unloadPropIds, List<PropId> hidePropIds, List<PropId> showPropIds) {
        private void apply(DraftSpi draft) {
            // These operations are idempotent for unloaded properties, so the same
            // target shape can be applied to cache hits and freshly loaded values.
            for (PropId propId : unloadPropIds) {
                draft.__unload(propId);
            }
            for (PropId propId : hidePropIds) {
                draft.__show(propId, false);
            }
            for (PropId propId : showPropIds) {
                draft.__show(propId, true);
            }
        }
    }
}
