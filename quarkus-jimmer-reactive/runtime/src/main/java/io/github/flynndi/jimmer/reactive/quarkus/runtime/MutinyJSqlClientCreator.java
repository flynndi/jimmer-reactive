package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.quarkus.arc.BeanCreator;
import io.quarkus.arc.SyntheticCreationalContext;
import io.quarkus.reactive.datasource.runtime.ReactiveDataSourceUtil;

public final class MutinyJSqlClientCreator implements BeanCreator<MutinyJSqlClient> {

    @Override
    public MutinyJSqlClient create(SyntheticCreationalContext<MutinyJSqlClient> context) {
        var name = (String) context.getParams().get(ReactiveSqlClientCreator.DATA_SOURCE_NAME);
        return new MutinyJSqlClient(context.getInjectedReference(ReactiveJSqlClient.class,
                ReactiveDataSourceUtil.qualifier(name)));
    }
}
