package org.babyfish.jimmer.sql.ast.impl.mutation;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Set;
import java.util.UUID;

import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.value.PropertyGetter;
import org.babyfish.jimmer.sql.meta.SingleColumn;
import org.babyfish.jimmer.sql.meta.impl.IdentityIdGenerator;
import org.babyfish.jimmer.sql.meta.impl.SequenceIdGenerator;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

/** Loaded, single-column values for one insert, in Jimmer's column order. */
record InsertColumns(Shape shape, int pendingIndex) {

    private static final Set<Class<?>> SCALARS = Set.of(
            String.class, byte[].class, Long.class, Integer.class, UUID.class, LocalDateTime.class, OffsetDateTime.class,
            Instant.class);

    static InsertColumns of(ReactiveJSqlClientImplementor client, ImmutableSpi entity, @Nullable ImmutableProp pending,
            boolean allowAssignedId) {
        return of(client, Shape.fullOf(client, entity.__type().getJavaClass()), entity, pending, allowAssignedId);
    }

    static InsertColumns of(ReactiveJSqlClientImplementor client, Shape full, ImmutableSpi entity,
            @Nullable ImmutableProp pending, boolean allowAssignedId) {
        var type = full.getType();
        var id = type.getIdProp();
        var generator = client.getGeneratorContext().getIdGenerator(type);
        boolean sequence = !entity.__isLoaded(id.getId()) && generator instanceof SequenceIdGenerator;
        if (!GeneratedIds.supports(id) || client.getScalarProvider(id) != null ||
                (entity.__isLoaded(id.getId()) && !allowAssignedId) || type.getVersionProp() != null ||
                type.getLogicalDeletedInfo() != null ||
                !type.getMappedIds().isEmpty() ||
                (!entity.__isLoaded(id.getId()) && !sequence && !(generator instanceof IdentityIdGenerator))) {
            throw new UnsupportedOperationException("Expected a single-column ID insert for " + type);
        }
        // Shape.of(entity) omits a reference whose target has no ID yet. Reserve that column
        // before executing the parent insert, so unsupported child shapes fail before either write.
        var discriminator = full.getSingleTableDiscriminator(entity);
        var columns = new ArrayList<PropertyGetter>();
        if (sequence)
            columns.add(full.getIdGetters().getFirst());
        int pendingIndex = -1;
        for (var getter : full.getGetters()) {
            var prop = getter.prop();
            if (getter != discriminator && !entity.__isLoaded(prop.getId())) {
                if (getter.metadata().hasDefaultValue()) {
                    throw new UnsupportedOperationException("Automatic defaults are not supported for " + prop);
                }
                continue;
            }
            var value = getter.metadata().getValueProp();
            if (!prop.isColumnDefinition() || !(prop.getStorage(client.getMetadataStrategy()) instanceof SingleColumn column) ||
                    !(SCALARS.contains(Classes.boxTypeOf(value.getReturnClass())) ||
                            column.getSqlElementType() != null || client.getScalarProvider(value) != null)) {
                throw new UnsupportedOperationException("Unsupported insert property " + prop);
            }
            if (getter.metadata().isForeignKey()) {
                var target = (ImmutableSpi) entity.__get(prop.getId());
                boolean unresolved = target != null && !target.__isLoaded(value.getId());
                if (unresolved != (prop == pending)) {
                    throw new IllegalArgumentException("Unexpected foreign key state for " + prop);
                }
                if (unresolved) {
                    if (!GeneratedIds.supports(value) || client.getScalarProvider(value) != null) {
                        throw new UnsupportedOperationException("Expected a generated scalar parent ID for " + prop);
                    }
                    pendingIndex = columns.size();
                }
            }
            columns.add(getter);
        }
        if (pending != null && pendingIndex == -1) {
            throw new IllegalArgumentException("No pending foreign key for " + pending);
        }
        if (columns.isEmpty()) {
            throw new UnsupportedOperationException("No loaded columns to insert for " + type);
        }
        return new InsertColumns(new Shape(type, columns), pendingIndex);
    }
}
