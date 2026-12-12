package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveBuildTimeConfig;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveBuildTimeConfig.Language;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveConfig;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveResource;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.MutinyJSqlClientCreator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.MutinyKSqlClientCreator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.ReactiveSqlClientCreator;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.cache.ReactiveCacheFlusherImpl;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.cache.ReactiveCacheFlusherCreator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.cache.TransactionCacheLifecycle;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.JimmerProviderBeans;
import io.quarkus.arc.ActiveResult;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.arc.deployment.SyntheticBeanBuildItem;
import io.quarkus.arc.deployment.ValidationPhaseBuildItem.ValidationErrorBuildItem;
import io.quarkus.arc.deployment.ValidationPhaseBuildItem;
import io.quarkus.bootstrap.classloading.QuarkusClassLoader;
import io.quarkus.datasource.common.runtime.DatabaseKind;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.gizmo2.Const;
import io.quarkus.gizmo2.desc.ConstructorDesc;
import io.quarkus.gizmo2.desc.MethodDesc;
import io.quarkus.reactive.datasource.deployment.ReactiveDataSourceBuildUtil;
import io.quarkus.reactive.datasource.spi.ReactiveDataSourceBuildItem;
import io.quarkus.reactive.transaction.runtime.ReactiveResource;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import jakarta.enterprise.inject.AmbiguousResolutionException;
import jakarta.enterprise.inject.Default;
import jakarta.enterprise.inject.spi.DeploymentException;
import jakarta.inject.Singleton;
import java.util.List;
import java.util.Set;
import org.jboss.jandex.AnnotationInstance;
import org.jboss.jandex.ClassType;
import org.jboss.jandex.ParameterizedType;

class JimmerReactiveProcessor {

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem("jimmer-reactive");
    }

    @BuildStep
    ValidationErrorBuildItem validateLanguage(JimmerReactiveBuildTimeConfig config) {
        if (config.enabled() && config.language() == Language.KOTLIN &&
                !QuarkusClassLoader.isClassPresentAtRuntime("io.github.flynndi.jimmer.reactive.kt.ReactiveKMutableRootQuery")) {
            return new ValidationErrorBuildItem(new ConfigurationException(
                    "quarkus.jimmer-reactive.language=kotlin requires io.github.flynndi:jimmer-reactive-sql-kotlin. " +
                            "Add it to your application using the same version as the extension.",
                    Set.of("quarkus.jimmer-reactive.language")
            ));
        }
        return null;
    }

    @BuildStep
    void registerClients(JimmerReactiveBuildTimeConfig config, List<ReactiveDataSourceBuildItem> dataSources,
                         BuildProducer<SyntheticBeanBuildItem> beans, BuildProducer<AdditionalBeanBuildItem> additional) {
        if (!config.enabled()) {
            return;
        }
        var postgres = dataSources.stream().filter(ds -> DatabaseKind.isPostgreSQL(ds.getDbKind())).toList();
        if (postgres.isEmpty()) {
            return;
        }
        additional.produce(AdditionalBeanBuildItem.builder()
                .addBeanClasses(JimmerProviderBeans.class, TransactionCacheLifecycle.class).build());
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
        for (var dataSource : postgres) {
            var name = dataSource.getName();
            var qualifier = ReactiveDataSourceBuildUtil.qualifier(name);
            var pool = ParameterizedType.create(InjectableInstance.class, ClassType.create(Pool.class));
            var flusher = ParameterizedType.create(InjectableInstance.class, ClassType.create(ReactiveCacheFlusher.class));
            beans.produce(clientBean(ReactiveCacheFlusherImpl.class, name)
                    .addType(ReactiveCacheFlusher.class)
                    .addInjectionPoint(ClassType.create(Vertx.class))
                    .addInjectionPoint(ClassType.create(JimmerReactiveConfig.class))
                    .addInjectionPoint(pool, qualifier)
                    .addInjectionPoint(ParameterizedType.create(InjectableInstance.class, ClassType.create(ReactiveCacheInvalidator.class)), qualifier)
                    .creator(ReactiveCacheFlusherCreator.class)
                    .done());
            beans.produce(clientBean(ReactiveJSqlClient.class, name)
                    .addInjectionPoint(pool, qualifier)
                    .addInjectionPoint(flusher, qualifier)
                    .addInjectionPoint(ClassType.create(JimmerProviderBeans.class))
                    .addInjectionPoint(ClassType.create(JimmerReactiveConfig.class))
                    .creator(ReactiveSqlClientCreator.class)
                    .done());
            beans.produce(clientBean(MutinyJSqlClient.class, name)
                    .addInjectionPoint(ClassType.create(ReactiveJSqlClient.class), qualifier)
                    .creator(MutinyJSqlClientCreator.class)
                    .done());
            if (config.language() == Language.KOTLIN) {
                beans.produce(clientBean(MutinyKSqlClient.class, name)
                        .addInjectionPoint(ClassType.create(MutinyJSqlClient.class), qualifier)
                        .creator(MutinyKSqlClientCreator.class)
                        .done());
            }
        }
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
                    ". JimmerReactiveResource must be selected to clean up the transactional data source.", ex)));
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
                    body.return_(body.invokeStatic(MethodDesc.of(type == ReactiveCacheFlusherImpl.class ?
                            ReactiveCacheFlusherCreator.class : ReactiveSqlClientCreator.class, "checkActive",
                            ActiveResult.class, String.class), Const.of(name)));
                });
    }
}
