// Jimmer Reactive: Resolve and cache generators for one reactive client.
package org.babyfish.jimmer.sql;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.di.ReactiveLogicalDeletedValueGeneratorProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveStrategyProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import org.babyfish.jimmer.impl.util.GenericValidator;
import org.babyfish.jimmer.impl.util.PropCache;
import org.babyfish.jimmer.impl.util.TypeCache;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.LogicalDeletedInfo;
import org.babyfish.jimmer.meta.ModelException;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.sql.di.AopProxyProvider;
import org.babyfish.jimmer.sql.meta.*;
import org.babyfish.jimmer.sql.meta.impl.IdGenerators;
import org.babyfish.jimmer.sql.meta.impl.LogicalDeletedValueGenerators;
import org.jetbrains.annotations.Nullable;

import java.lang.annotation.Annotation;
import java.lang.reflect.Type;
import java.util.Map;
import java.util.Objects;

public final class GeneratorManager implements GeneratorContext {

    private final MetadataStrategy metadataStrategy;

    private final TypeCache<IdGenerator> idGeneratorCache =
            new TypeCache<>(this::createIdGenerator, true);

    private final TypeCache<LogicalDeletedValueGenerator<?>> logicalDeletedTypeCache =
            new TypeCache<>(this::createLogicalDeletedValueGenerator, true);

    private final PropCache<LogicalDeletedValueGenerator<?>> logicalDeletedPropCache =
            new PropCache<>(this::createLogicalDeletedValueGenerator, true);

    private final ReactiveJSqlClient client;
    private final AopProxyProvider aop;
    private final Map<Class<?>, IdGenerator> idGeneratorMap;
    private final ReactiveUserIdGeneratorProvider userIdProvider;
    private final ReactiveLogicalDeletedValueGeneratorProvider logicalDeletedProvider;

    public GeneratorManager(MetadataStrategy metadataStrategy, ReactiveJSqlClient client,
                            Map<Class<?>, IdGenerator> idGeneratorMap,
                            ReactiveUserIdGeneratorProvider userIdProvider,
                            ReactiveLogicalDeletedValueGeneratorProvider logicalDeletedProvider,
                            AopProxyProvider aop) {
        this.metadataStrategy = metadataStrategy;
        this.client = client;
        this.aop = aop;
        this.idGeneratorMap = idGeneratorMap;
        this.userIdProvider = userIdProvider;
        this.logicalDeletedProvider = logicalDeletedProvider;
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
        return userIdProvider.get(ref, client);
    }

    @Override
    @SuppressWarnings("unchecked")
    public UserIdGenerator<?> getUserIdGenerator(Class<?> type) throws Exception {
        var generatorType = (Class<? extends UserIdGenerator<?>>) type.asSubclass(UserIdGenerator.class);
        return Objects.requireNonNull(userIdProvider.get(generatorType, client), "ID generator provider returned null");
    }

    @Override
    public LogicalDeletedValueGenerator<?> getLogicalDeletedValueGenerator(String ref) throws Exception {
        return logicalDeletedProvider.get(ref, client);
    }

    @Override
    @SuppressWarnings("unchecked")
    public LogicalDeletedValueGenerator<?> getLogicalDeletedValueGenerator(Class<?> type) throws Exception {
        var generatorType = (Class<? extends LogicalDeletedValueGenerator<?>>) type.asSubclass(LogicalDeletedValueGenerator.class);
        return Objects.requireNonNull(logicalDeletedProvider.get(generatorType, client), "Logical deletion generator provider returned null");
    }

    private IdGenerator createIdGenerator(ImmutableType type) {
        IdGenerator generator = idGeneratorMap.get(type.getJavaClass());
        if (generator == null) {
            generator = idGeneratorMap.get(null);
        }
        if (generator != null) {
            return generator;
        }
        var id = type.getIdProp();
        var annotation = id.getAnnotation(GeneratedValue.class);
        if (annotation != null && !annotation.generatorRef().isEmpty() &&
                annotation.generatorType() == UserIdGenerator.None.class && annotation.sequenceName().isEmpty() &&
                (annotation.strategy() == GenerationType.AUTO || annotation.strategy() == GenerationType.USER)) {
            return byRef(userIdProvider, annotation.generatorRef(), id, id.getGenericType(),
                    GeneratedValue.class, UserIdGenerator.class);
        }
        return IdGenerators.of(type, metadataStrategy, this);
    }

    private LogicalDeletedValueGenerator<?> createLogicalDeletedValueGenerator(ImmutableType type) {
        return logicalGenerator(type.getLogicalDeletedInfo());
    }

    private LogicalDeletedValueGenerator<?> createLogicalDeletedValueGenerator(ImmutableProp prop) {
        MiddleTable middleTable = prop.getStorage(metadataStrategy);
        return logicalGenerator(middleTable.getLogicalDeletedInfo());
    }

    private LogicalDeletedValueGenerator<?> logicalGenerator(@Nullable LogicalDeletedInfo info) {
        if (info != null && info.getGeneratorRef() != null) {
            return byRef(logicalDeletedProvider, info.getGeneratorRef(), info.getProp(), info.getType(),
                    info.getColumnName() == null ? LogicalDeleted.class : JoinTable.LogicalDeletedFilter.class,
                    LogicalDeletedValueGenerator.class);
        }
        return LogicalDeletedValueGenerators.of(info, this);
    }

    // Jimmer 0.12.6 dereferences a missing generator while reporting failed named lookups.
    private <T> T byRef(ReactiveStrategyProvider<T> provider, String ref, ImmutableProp prop, Type valueType,
                        Class<? extends Annotation> annotation, Class<?> generatorInterface) {
        T generator;
        try {
            generator = Objects.requireNonNull(provider.get(ref, client), "Provider returned null");
        } catch (Exception ex) {
            throw new ModelException("Cannot resolve generator '" + ref + "' for " + prop, ex);
        }
        // A JDK proxy erases the type argument. Validate its target, but keep invoking the proxy.
        var type = Objects.requireNonNullElse(aop.getTargetClass(generator), generator.getClass());
        new GenericValidator(prop, annotation, type, generatorInterface)
                .expect(0, valueType).validate();
        return generator;
    }
}
