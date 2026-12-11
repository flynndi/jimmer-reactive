package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveBuildTimeConfig;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveConfig;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveResource;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.MutinyJSqlClientCreator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.ReactiveSqlClientCreator;
import io.quarkus.arc.ActiveResult;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.arc.deployment.SyntheticBeanBuildItem;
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
import io.vertx.sqlclient.Pool;
import jakarta.inject.Singleton;
import org.jboss.jandex.ClassType;
import org.jboss.jandex.ParameterizedType;

import java.util.List;

class JimmerReactiveProcessor {

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem("jimmer-reactive");
    }

    @BuildStep
    void registerClients(JimmerReactiveBuildTimeConfig config, List<ReactiveDataSourceBuildItem> dataSources,
                         BuildProducer<SyntheticBeanBuildItem> beans) {
        if (!config.enabled()) {
            return;
        }
        var postgres = dataSources.stream().filter(ds -> DatabaseKind.isPostgreSQL(ds.getDbKind())).toList();
        if (postgres.isEmpty()) {
            return;
        }
        beans.produce(SyntheticBeanBuildItem.configure(JimmerReactiveResource.class)
                .addType(ReactiveResource.class)
                .scope(Singleton.class)
                .reserve(true)
                .priority(0)
                .creator(generation -> {
                    var body = generation.createMethod();
                    body.return_(body.new_(ConstructorDesc.of(JimmerReactiveResource.class)));
                })
                .done());
        for (var dataSource : postgres) {
            var name = dataSource.getName();
            var qualifier = ReactiveDataSourceBuildUtil.qualifier(name);
            beans.produce(clientBean(ReactiveJSqlClient.class, name)
                    .addInjectionPoint(ParameterizedType.create(InjectableInstance.class, ClassType.create(Pool.class)), qualifier)
                    .addInjectionPoint(ClassType.create(JimmerReactiveConfig.class))
                    .creator(ReactiveSqlClientCreator.class)
                    .done());
            beans.produce(clientBean(MutinyJSqlClient.class, name)
                    .addInjectionPoint(ClassType.create(ReactiveJSqlClient.class), qualifier)
                    .creator(MutinyJSqlClientCreator.class)
                    .done());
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
                    body.return_(body.invokeStatic(MethodDesc.of(ReactiveSqlClientCreator.class, "checkActive",
                            ActiveResult.class, String.class), Const.of(name)));
                });
    }
}
