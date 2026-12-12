package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKInitializer;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.SqlClientBeans;
import io.quarkus.arc.Arc;
import io.quarkus.arc.BeanCreator;
import io.quarkus.arc.SyntheticCreationalContext;
import io.quarkus.reactive.datasource.runtime.ReactiveDataSourceUtil;

public final class MutinyKSqlClientCreator implements BeanCreator<MutinyKSqlClient> {

    @Override
    public MutinyKSqlClient create(SyntheticCreationalContext<MutinyKSqlClient> context) {
        var name = (String) context.getParams().get(ReactiveSqlClientCreator.DATA_SOURCE_NAME);
        try {
            var client = new MutinyKSqlClient(context.getInjectedReference(MutinyJSqlClient.class,
                    ReactiveDataSourceUtil.qualifier(name)));
            var beans = new SqlClientBeans(Arc.requireContainer(), name,
                    context.getInjectedReference(SqlClientBeans.Dependencies.class));
            for (var initializer : beans.matching(MutinyKInitializer.class)) {
                initializer.initialize(client);
            }
            return client;
        } catch (RuntimeException | Error ex) {
            context.release();
            throw ex;
        }
    }
}
