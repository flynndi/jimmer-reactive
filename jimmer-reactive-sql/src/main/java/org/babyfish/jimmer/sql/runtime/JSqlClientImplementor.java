package org.babyfish.jimmer.sql.runtime;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.meta.MetadataStrategy;

/** Metadata accessed by the precompiled Jimmer Kotlin SQL expressions. */
public sealed interface JSqlClientImplementor permits ReactiveJSqlClientImplementor {
    Dialect getDialect();

    MetadataStrategy getMetadataStrategy();

    <T, S> ScalarProvider<T, S> getScalarProvider(ImmutableProp prop);
}
