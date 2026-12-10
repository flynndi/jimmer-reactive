package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveConfig;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.ReactiveSqlClientCreator;
import io.quarkus.arc.deployment.SyntheticBeanBuildItem;
import io.quarkus.datasource.common.runtime.DatabaseKind;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.reactive.datasource.spi.ReactiveDataSourceBuildItem;
import io.vertx.sqlclient.Pool;
import jakarta.inject.Singleton;
import org.jboss.jandex.ClassType;

import java.util.List;

class JimmerReactiveProcessor {

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem("jimmer-reactive");
    }

    @BuildStep
    void registerClient(List<ReactiveDataSourceBuildItem> dataSources,
                        BuildProducer<SyntheticBeanBuildItem> beans) {
        for (var dataSource : dataSources) {
            if (dataSource.isDefault() && DatabaseKind.isPostgreSQL(dataSource.getDbKind())) {
                beans.produce(SyntheticBeanBuildItem.configure(ReactiveJSqlClient.class)
                        .scope(Singleton.class)
                        .reserve(true)
                        .priority(0)
                        .unremovable()
                        .addInjectionPoint(ClassType.create(Pool.class))
                        .addInjectionPoint(ClassType.create(JimmerReactiveConfig.class))
                        .creator(ReactiveSqlClientCreator.class)
                        .done());
                return;
            }
        }
    }
}
