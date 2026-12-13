// Jimmer Reactive: Use the shared query and metadata contract.
package org.babyfish.jimmer.sql.ast.impl;

import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.meta.EmbeddedLevel;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.util.ArrayUtils;
import org.babyfish.jimmer.sql.collection.TypedList;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.meta.SingleColumn;
import org.babyfish.jimmer.sql.meta.Storage;
import org.babyfish.jimmer.sql.runtime.*;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.lang.reflect.Array;
import java.time.LocalDateTime;
import java.util.Collection;

import static org.babyfish.jimmer.sql.ScalarProviderUtils.getSqlType;
import static org.babyfish.jimmer.sql.ScalarProviderUtils.toSql;

public class Variables {

    public static Object process(
            @Nullable Object value,
            @NotNull ImmutableProp prop,
            @NotNull ReactiveJSqlClientImplementor sqlClient
    ) {
        return process(value, prop, true, sqlClient);
    }

    @SuppressWarnings("unchecked")
    public static Object process(
            @Nullable Object value,
            @NotNull ImmutableProp prop,
            boolean applyScalarProvider,
            @NotNull ReactiveJSqlClientImplementor sqlClient
    ) {
        if (value instanceof DbLiteral) {
            return value;
        }
        if (prop.isReference(TargetLevel.ENTITY)) {
            if (value != null) {
                value = ((ImmutableSpi) value).__get(prop.getTargetType().getIdProp().getId());
            }
            prop = prop.getTargetType().getIdProp();
        }
        if (prop.isEmbedded(EmbeddedLevel.SCALAR)) {
            return new DbLiteral.DbValue(prop, value, false);
        }
        if (applyScalarProvider) {
            ScalarProvider<Object, Object> scalarProvider = sqlClient.getScalarProvider(prop);
            if (scalarProvider != null && value != null) {
                try {
                    value = toSql(value, scalarProvider, sqlClient.getDialect());
                } catch (Exception ex) {
                    throw new ExecutionException(
                            "Cannot convert property " + prop + " to SQL with " + scalarProvider, ex
                    );
                }
            }
            if (value == null) {
                return new DbLiteral.DbNull(
                        scalarProvider != null ?
                                getSqlType(scalarProvider, sqlClient.getDialect()) :
                                prop.getReturnClass()
                        );
            }
            if (scalarProvider != null) {
                return scalarProvider.isJsonScalar() ?
                        new DbLiteral.DbValue(prop, value, true) :
                        handleArray(value, prop, sqlClient);
            }
        }
        if (value == null) {
            return new DbLiteral.DbNull(prop.getReturnClass());
        }
        if (value instanceof Collection<?> && prop.isScalar(TargetLevel.ENTITY)) {
            Object[] arr = (Object[]) Array.newInstance(Classes.boxTypeOf(prop.getElementClass()), ((Collection<?>) value).size());
            ((Collection<Object>) value).toArray(arr);
            value = arr;
        }
        return handleArray(value, prop, sqlClient);
    }

    private static Object handleArray(
            Object value,
            ImmutableProp prop,
            ReactiveJSqlClientImplementor sqlClient
    ) {
        if (value.getClass().isArray()) {
            Storage storage = prop.getStorage(sqlClient.getMetadataStrategy());
            if (storage instanceof SingleColumn) {
                SingleColumn singleColumn = (SingleColumn) storage;
                if (singleColumn.getSqlElementType() != null) {
                    return new TypedList<>(singleColumn.getSqlElementType(), ArrayUtils.toObject(value));
                }
            }
        }
        return timestamp(value, sqlClient);
    }

    private static Object timestamp(Object value, ReactiveJSqlClientImplementor client) {
        // Match MemoryResultSet.getTimestamp when the client zone differs from the JVM default.
        if (value instanceof java.util.Date date && !(date instanceof java.sql.Date || date instanceof java.sql.Time)) {
            return LocalDateTime.ofInstant(date.toInstant(), client.getZoneId());
        }
        return value;
    }

    /** Parameter descriptor used by Jimmer's precompiled Kotlin literal expressions. */
    public static Object process(@Nullable Object value, @NotNull Class<?> type, @NotNull JSqlClientImplementor sqlClient) {
        return process(value, type, (ReactiveJSqlClientImplementor) sqlClient);
    }

    @SuppressWarnings("unchecked")
    public static Object process(
            @Nullable Object value,
            @NotNull Class<?> type,
            @NotNull ReactiveJSqlClientImplementor sqlClient
    ) {
        ScalarProvider<?, ?> scalarProvider = sqlClient.getScalarProvider(type);
        if (value == null) {
            return new DbLiteral.DbNull(
                    scalarProvider != null ?
                            getSqlType(scalarProvider, sqlClient.getDialect()) :
                            type
            );
        }
        if (scalarProvider != null) {
            try {
                Object sqlValue = toSql(value, (ScalarProvider<Object, Object>) scalarProvider, sqlClient.getDialect());
                return sqlValue != null ? timestamp(sqlValue, sqlClient) :
                        new DbLiteral.DbNull(getSqlType(scalarProvider, sqlClient.getDialect()));
            } catch (Exception e) {
                throw new ExecutionException(
                        "Cannot convert " + type.getName() + " to SQL with " + scalarProvider, e
                );
            }
        }
        return timestamp(value, sqlClient);
    }
}
