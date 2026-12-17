package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

import jakarta.enterprise.inject.AmbiguousResolutionException;
import jakarta.enterprise.inject.Default;
import jakarta.enterprise.inject.spi.DeploymentException;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.DraftPreProcessor;
import org.babyfish.jimmer.sql.cache.CacheAbandonedCallback;
import org.babyfish.jimmer.sql.di.AopProxyProvider;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.meta.DatabaseNamingStrategy;
import org.babyfish.jimmer.sql.meta.DatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.meta.LogicalDeletedValueGenerator;
import org.babyfish.jimmer.sql.meta.MetaStringResolver;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.PropScalarProviderFactory;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;
import org.jboss.jandex.AnnotationInstance;
import org.jboss.jandex.ClassType;
import org.jboss.jandex.DotName;
import org.jboss.jandex.ParameterizedType;
import org.jboss.jandex.Type;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.di.ReactiveLogicalDeletedValueGeneratorProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveTransientResolverProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKCustomizer;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKInitializer;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerConfigValidator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveBuildTimeConfig;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveBuildTimeConfig.Language;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveConfig;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveResource;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.MutinyJSqlClientCreator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.MutinyKSqlClientCreator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.ReactiveKSqlClientCreator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.ReactiveSqlClientCreator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.cache.ReactiveCacheFlusherCreator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.cache.ReactiveCacheFlusherImpl;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.cache.TransactionCacheLifecycle;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.JimmerExecutionBeans;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.JimmerLanguageBeans;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.SqlClientBeans;
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveInitializer;
import io.quarkus.arc.ActiveResult;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.arc.deployment.SyntheticBeanBuildItem;
import io.quarkus.arc.deployment.UnremovableBeanBuildItem;
import io.quarkus.arc.deployment.ValidationPhaseBuildItem;
import io.quarkus.arc.deployment.ValidationPhaseBuildItem.ValidationErrorBuildItem;
import io.quarkus.bootstrap.classloading.QuarkusClassLoader;
import io.quarkus.datasource.common.runtime.DatabaseKind;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.gizmo2.Const;
import io.quarkus.gizmo2.desc.ConstructorDesc;
import io.quarkus.gizmo2.desc.MethodDesc;
import io.quarkus.jackson.spi.ClassPathJacksonModuleBuildItem;
import io.quarkus.reactive.datasource.deployment.ReactiveDataSourceBuildUtil;
import io.quarkus.reactive.datasource.spi.ReactiveDataSourceBuildItem;
import io.quarkus.reactive.transaction.runtime.ReactiveResource;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;

class JimmerReactiveProcessor {
    private static final String KOTLIN_ADAPTER = "io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient";
    static final String MAPPER3 = "tools.jackson.databind.json.JsonMapper";
    static final String MAPPER2 = "com.fasterxml.jackson.databind.ObjectMapper";

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem("jimmer-reactive");
    }

    @BuildStep
    ClassPathJacksonModuleBuildItem registerJacksonModule(JimmerReactiveBuildTimeConfig config) {
        if (!config.enabled() || !QuarkusClassLoader.isClassPresentAtRuntime(MAPPER3)) {
            return null;
        }
        // Quarkus installs this on its JsonMapper builder. SQL codecs can still use data-source-specific mappers.
        return new ClassPathJacksonModuleBuildItem("org.babyfish.jimmer.jackson.v3.ImmutableModuleV3");
    }

    @BuildStep
    ValidationErrorBuildItem validateLanguage(JimmerReactiveBuildTimeConfig config) {
        if (config.enabled() && missingKotlinAdapter(config)) {
            return new ValidationErrorBuildItem(new ConfigurationException(
                    "quarkus.jimmer-reactive.language=kotlin requires io.github.flynndi:jimmer-reactive-sql-kotlin. " +
                            "Add it to your application using the same version as the extension.",
                    Set.of("quarkus.jimmer-reactive.language")));
        }
        return null;
    }

    private static boolean missingKotlinAdapter(JimmerReactiveBuildTimeConfig config) {
        return config.language() == Language.KOTLIN && !QuarkusClassLoader.isClassPresentAtRuntime(KOTLIN_ADAPTER);
    }

    @BuildStep
    void registerClients(JimmerReactiveBuildTimeConfig config, List<ReactiveDataSourceBuildItem> dataSources,
            BuildProducer<SyntheticBeanBuildItem> beans, BuildProducer<AdditionalBeanBuildItem> additional,
            BuildProducer<UnremovableBeanBuildItem> retained) {
        if (!config.enabled()) {
            return;
        }
        var supported = new LinkedHashMap<ReactiveDataSourceBuildItem, DatabaseProduct>();
        for (var source : dataSources) {
            var product = switch (DatabaseKind.normalize(source.getDbKind())) {
                case DatabaseKind.POSTGRESQL -> DatabaseProduct.POSTGRESQL;
                case DatabaseKind.MYSQL -> DatabaseProduct.MYSQL;
                case DatabaseKind.MARIADB -> DatabaseProduct.MARIADB;
                case DatabaseKind.MSSQL, "microsoft sql server" -> DatabaseProduct.SQL_SERVER;
                case DatabaseKind.ORACLE -> DatabaseProduct.ORACLE;
                // H2 requires an application-provided Pool backed by the optional Vert.x JDBC client.
                case DatabaseKind.H2 -> QuarkusClassLoader.isClassPresentAtRuntime("io.vertx.jdbcclient.JDBCPool")
                        ? DatabaseProduct.H2
                        : null;
                case null, default -> null;
            };
            if (product != null)
                supported.put(source, product);
        }
        if (supported.isEmpty() || missingKotlinAdapter(config)) {
            return;
        }
        boolean kotlin = config.language() == Language.KOTLIN;
        registerStrategies(kotlin, additional, retained);
        beans.produce(SyntheticBeanBuildItem.configure(JimmerReactiveResource.class)
                .addType(ReactiveResource.class)
                .scope(Singleton.class)
                .reserve(true)
                .priority(0)
                .unremovable()
                .creator(generation -> {
                    var body = generation.createMethod();
                    body.return_(body.new_(ConstructorDesc.of(JimmerReactiveResource.class)));
                })
                .done());
        supported.forEach((dataSource, product) -> {
            var name = dataSource.getName();
            var qualifier = ReactiveDataSourceBuildUtil.qualifier(name);
            var pool = ParameterizedType.create(InjectableInstance.class, ClassType.create(Pool.class));
            var flusher = ParameterizedType.create(InjectableInstance.class, ClassType.create(ReactiveCacheFlusher.class));
            beans.produce(clientBean(ReactiveCacheFlusherImpl.class, name)
                    .param(ReactiveSqlClientCreator.DB_KIND, product)
                    .addType(ReactiveCacheFlusher.class)
                    .addInjectionPoint(ClassType.create(Vertx.class))
                    .addInjectionPoint(ClassType.create(JimmerReactiveConfig.class))
                    .addInjectionPoint(pool, qualifier)
                    .addInjectionPoint(ParameterizedType.create(InjectableInstance.class,
                            ClassType.create(ReactiveCacheInvalidator.class)), qualifier)
                    .addInjectionPoint(
                            ParameterizedType.create(InjectableInstance.class, ClassType.create(ReactiveJSqlClient.class)),
                            qualifier)
                    .creator(ReactiveCacheFlusherCreator.class)
                    .done());
            // Only an application-specified version can enable version-dependent locking syntax.
            var version = dataSource.isDbVersionUserSpecified() ? dataSource.getDbVersion().orElse("") : "";
            beans.produce(clientBean(ReactiveJSqlClient.class, name)
                    .param(ReactiveSqlClientCreator.DB_KIND, product)
                    .param(ReactiveSqlClientCreator.DB_VERSION, version)
                    .addInjectionPoint(pool, qualifier)
                    .addInjectionPoint(flusher, qualifier)
                    .addInjectionPoint(ClassType.create(JimmerReactiveBuildTimeConfig.class))
                    .addInjectionPoint(ClassType.create(JimmerLanguageBeans.class))
                    .addInjectionPoint(ClassType.create(JimmerExecutionBeans.class))
                    .addInjectionPoint(ClassType.create(SqlClientBeans.Dependencies.class))
                    .addInjectionPoint(ClassType.create(JimmerReactiveConfig.class))
                    .creator(ReactiveSqlClientCreator.class)
                    .done());
            beans.produce(clientBean(MutinyJSqlClient.class, name)
                    .addInjectionPoint(ClassType.create(ReactiveJSqlClient.class), qualifier)
                    .creator(MutinyJSqlClientCreator.class)
                    .done());
            if (kotlin) {
                beans.produce(clientBean(ReactiveKSqlClient.class, name)
                        .addInjectionPoint(ClassType.create(ReactiveJSqlClient.class), qualifier)
                        .creator(ReactiveKSqlClientCreator.class)
                        .done());
                beans.produce(clientBean(MutinyKSqlClient.class, name)
                        .addInjectionPoint(ClassType.create(MutinyJSqlClient.class), qualifier)
                        .addInjectionPoint(ClassType.create(SqlClientBeans.Dependencies.class))
                        .creator(MutinyKSqlClientCreator.class)
                        .done());
            }
        });
    }

    private static void registerStrategies(boolean kotlin, BuildProducer<AdditionalBeanBuildItem> additional,
            BuildProducer<UnremovableBeanBuildItem> retained) {
        // Keep unavailable Kotlin and Jackson APIs out of the native image's reachable code.
        var adapters = AdditionalBeanBuildItem.builder().setDefaultScope(DotName.createSimple(Singleton.class))
                .addBeanClasses(SqlClientBeans.Dependencies.class, JimmerConfigValidator.class,
                        TransactionCacheLifecycle.class, JimmerExecutionBeans.class)
                .addBeanClass(kotlin ? JimmerLanguageBeans.KotlinExtensions.class : JimmerLanguageBeans.JavaExtensions.class);
        if (QuarkusClassLoader.isClassPresentAtRuntime(MAPPER3)) {
            adapters.addBeanClass(JimmerExecutionBeans.Jackson3.class);
        }
        if (QuarkusClassLoader.isClassPresentAtRuntime(MAPPER2)) {
            adapters.addBeanClass(JimmerExecutionBeans.Jackson2.class);
        }
        additional.produce(adapters.build());
        // These extension points are resolved dynamically for each data source.
        retained.produce(UnremovableBeanBuildItem.beanTypes(
                ReactiveUserIdGeneratorProvider.class, ReactiveLogicalDeletedValueGeneratorProvider.class,
                ReactiveTransientResolverProvider.class, UserIdGenerator.class, LogicalDeletedValueGenerator.class,
                ReactiveTransientResolver.class, AopProxyProvider.class, ScalarProvider.class, PropScalarProviderFactory.class,
                EntityManager.class,
                DatabaseSchemaStrategy.class, DatabaseNamingStrategy.class, MetaStringResolver.class, Dialect.class,
                ReactiveExecutor.class, SqlFormatter.class, JsonCodec.class, ReactiveExceptionTranslator.class,
                ReactiveCacheFactory.class, CacheAbandonedCallback.class,
                DraftPreProcessor.class, DraftInterceptor.class,
                kotlin ? MutinyKCustomizer.class : ReactiveCustomizer.class,
                kotlin ? MutinyKInitializer.class : ReactiveInitializer.class));
        retained.produce(new UnremovableBeanBuildItem(bean -> bean.getTypes().stream()
                .anyMatch(type -> type.kind() == Type.Kind.PARAMETERIZED_TYPE
                        && type.name().equals(DotName.createSimple(Consumer.class))
                        && type.asParameterizedType().arguments().get(0).name()
                                .equals(DotName.createSimple(ReactiveJSqlClient.Builder.class)))));
        retained.produce(UnremovableBeanBuildItem.beanTypes(
                kotlin ? DotName.createSimple("org.babyfish.jimmer.sql.kt.filter.KFilter") : DotName.createSimple(Filter.class),
                DotName.createSimple(MAPPER3), DotName.createSimple(MAPPER2)));
    }

    @BuildStep
    void validateTransactionResource(ValidationPhaseBuildItem validation, BuildProducer<ValidationErrorBuildItem> errors) {
        // Match the unqualified Instance<ReactiveResource> used by Quarkus' transaction interceptor.
        var resolver = validation.getBeanResolver();
        var candidates = resolver.resolveBeans(ClassType.create(ReactiveResource.class),
                AnnotationInstance.builder(Default.class).build());
        var jimmerType = ClassType.create(JimmerReactiveResource.class);
        if (candidates.stream().noneMatch(bean -> bean.isSynthetic() && bean.getProviderType().equals(jimmerType))) {
            return;
        }
        try {
            var selected = resolver.resolveAmbiguity(candidates);
            if (!selected.getProviderType().equals(jimmerType)) {
                errors.produce(new ValidationErrorBuildItem(new DeploymentException(
                        "The default ReactiveResource resolves to " + selected +
                                ". JimmerReactiveResource must be selected to clean up the transactional data source.")));
            }
        } catch (AmbiguousResolutionException ex) {
            errors.produce(new ValidationErrorBuildItem(new DeploymentException(
                    "Ambiguous default ReactiveResource beans " + candidates +
                            ". JimmerReactiveResource must be selected to clean up the transactional data source.",
                    ex)));
        }
    }

    private static SyntheticBeanBuildItem.ExtendedBeanConfigurator clientBean(Class<?> type, String name) {
        return SyntheticBeanBuildItem.configure(type)
                .scope(Singleton.class)
                .addQualifier(ReactiveDataSourceBuildUtil.qualifier(name))
                .reserve(true)
                .priority(0)
                .unremovable()
                .param(ReactiveSqlClientCreator.DATA_SOURCE_NAME, name)
                .checkActive(generation -> {
                    var body = generation.checkActiveMethod();
                    body.return_(body.invokeStatic(MethodDesc.of(
                            type == ReactiveCacheFlusherImpl.class ? ReactiveCacheFlusherCreator.class
                                    : ReactiveSqlClientCreator.class,
                            "checkActive",
                            ActiveResult.class, String.class), Const.of(name)));
                });
    }
}
