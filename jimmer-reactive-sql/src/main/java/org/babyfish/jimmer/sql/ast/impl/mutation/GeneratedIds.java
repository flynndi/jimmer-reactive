package org.babyfish.jimmer.sql.ast.impl.mutation;

import java.util.UUID;

import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.babyfish.jimmer.sql.meta.impl.IdentityIdGenerator;
import org.babyfish.jimmer.sql.meta.impl.SequenceIdGenerator;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

/** Scalar ID validation and generator selection shared by single and batch saves. */
public final class GeneratedIds {
    private GeneratedIds() {
    }

    public static boolean supports(ImmutableProp id) {
        Class<?> type = Classes.boxTypeOf(id.getReturnClass());
        return type == Long.class || type == Integer.class || type == UUID.class || type == String.class;
    }

    public static Object requireValue(ImmutableProp id, Object value) {
        Class<?> type = Classes.boxTypeOf(id.getReturnClass());
        if (!type.isInstance(value)) {
            String expected = type == Long.class ? "bigint" : type.getSimpleName();
            throw new ExecutionException("Expected a non-null " + expected + " ID for " + id);
        }
        return value;
    }

    public static boolean requiresKey(ReactiveJSqlClientImplementor client, ImmutableSpi entity) {
        var type = entity.__type();
        return !client.getDialect().isInsertReturningSupported() && !entity.__isLoaded(type.getIdProp().getId()) &&
                client.getGeneratorContext().getIdGenerator(type) instanceof IdentityIdGenerator;
    }

    public static @Nullable String sequenceSql(ReactiveJSqlClientImplementor client, ImmutableSpi entity) {
        var type = entity.__type();
        if (!entity.__isLoaded(type.getIdProp().getId()) &&
                client.getGeneratorContext().getIdGenerator(type) instanceof SequenceIdGenerator sequence)
            return client.getDialect().getSelectIdFromSequenceSql(sequence.getSequenceName());
        return null;
    }

    /** Generate only the insert candidate. The caller retains the original entity for key matching. */
    public static ImmutableSpi forInsert(ReactiveJSqlClientImplementor client, ImmutableSpi original) {
        var type = original.__type();
        var id = type.getIdProp();
        if (original.__isLoaded(id.getId()) ||
                !(client.getGeneratorContext().getIdGenerator(type) instanceof UserIdGenerator<?> generator)) {
            return original;
        }
        var generated = requireValue(id, generator.generate(type.getJavaClass()));
        return Internal.requiresNewDraftContext(ctx -> {
            DraftSpi draft = ctx.toDraftObject(original);
            draft.__set(id.getId(), generated);
            return ctx.resolveObject(original);
        });
    }
}
