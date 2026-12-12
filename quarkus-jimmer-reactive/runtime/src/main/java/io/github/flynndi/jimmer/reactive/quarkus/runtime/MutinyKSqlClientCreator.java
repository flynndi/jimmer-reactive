package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKSqlClient;
import io.quarkus.arc.BeanCreator;
import io.quarkus.arc.SyntheticCreationalContext;
import io.quarkus.reactive.datasource.runtime.ReactiveDataSourceUtil;

public final class MutinyKSqlClientCreator implements BeanCreator<MutinyKSqlClient> {

    @Override
    public MutinyKSqlClient create(SyntheticCreationalContext<MutinyKSqlClient> context) {
        var name = (String) context.getParams().get(ReactiveSqlClientCreator.DATA_SOURCE_NAME);
        return new MutinyKSqlClient(context.getInjectedReference(MutinyJSqlClient.class,
                ReactiveDataSourceUtil.qualifier(name)));
    }
}
