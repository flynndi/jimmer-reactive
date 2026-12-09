// Jimmer Reactive: Resolve standalone generators without a JDBC SQL client.
package org.babyfish.jimmer.sql;

import org.babyfish.jimmer.impl.util.PropCache;
import org.babyfish.jimmer.impl.util.TypeCache;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.LogicalDeletedInfo;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.sql.di.StrategyProvider;
import org.babyfish.jimmer.sql.meta.*;
import org.babyfish.jimmer.sql.meta.impl.IdGenerators;
import org.babyfish.jimmer.sql.meta.impl.LogicalDeletedValueGenerators;
import org.jetbrains.annotations.Nullable;

public final class GeneratorManager implements GeneratorContext {

    private final MetadataStrategy metadataStrategy;

    private final TypeCache<IdGenerator> idGeneratorCache =
            new TypeCache<>(this::createIdGenerator, true);

    private final TypeCache<LogicalDeletedValueGenerator<?>> logicalDeletedTypeCache =
            new TypeCache<>(this::createLogicalDeletedValueGenerator, true);

    private final PropCache<LogicalDeletedValueGenerator<?>> logicalDeletedPropCache =
            new PropCache<>(this::createLogicalDeletedValueGenerator, true);

    public GeneratorManager(MetadataStrategy metadataStrategy) {
        this.metadataStrategy = metadataStrategy;
    }

    @Override
    public IdGenerator getIdGenerator(ImmutableType type) {
        return idGeneratorCache.get(type);
    }

    @Override
    @Nullable
    public LogicalDeletedValueGenerator<?> getLogicalDeletedValueGenerator(@Nullable LogicalDeletedInfo info) {
        if (info == null) {
            return null;
        }
        ImmutableProp prop = info.getProp();
        if (!prop.isAssociation(TargetLevel.ENTITY)) {
            return logicalDeletedTypeCache.get(prop.getDeclaringType());
        }
        ImmutableProp mappedBy = prop.getMappedBy();
        return logicalDeletedPropCache.get(mappedBy != null ? mappedBy : prop);
    }

    @Override
    public UserIdGenerator<?> getUserIdGenerator(String ref) throws Exception {
        throw unresolved(ref);
    }

    @Override
    public UserIdGenerator<?> getUserIdGenerator(Class<?> type) throws Exception {
        return StrategyProvider.newDefaultInstance(type.asSubclass(UserIdGenerator.class));
    }

    @Override
    public LogicalDeletedValueGenerator<?> getLogicalDeletedValueGenerator(String ref) throws Exception {
        throw unresolved(ref);
    }

    @Override
    public LogicalDeletedValueGenerator<?> getLogicalDeletedValueGenerator(Class<?> type) throws Exception {
        return StrategyProvider.newDefaultInstance(type.asSubclass(LogicalDeletedValueGenerator.class));
    }

    private static UnsupportedOperationException unresolved(String ref) {
        return new UnsupportedOperationException("A framework provider is required for generator reference: " + ref);
    }

    private IdGenerator createIdGenerator(ImmutableType type) {
        return IdGenerators.of(type, metadataStrategy, this);
    }

    private LogicalDeletedValueGenerator<?> createLogicalDeletedValueGenerator(ImmutableType type) {
        return LogicalDeletedValueGenerators.of(type.getLogicalDeletedInfo(), this);
    }

    private LogicalDeletedValueGenerator<?> createLogicalDeletedValueGenerator(ImmutableProp prop) {
        MiddleTable middleTable = prop.getStorage(metadataStrategy);
        return LogicalDeletedValueGenerators.of(middleTable.getLogicalDeletedInfo(), this);
    }
}
