package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinySqlClient;
import io.quarkus.arc.BeanCreator;
import io.quarkus.arc.SyntheticCreationalContext;
import io.quarkus.reactive.datasource.runtime.ReactiveDataSourceUtil;

public final class MutinySqlClientCreator implements BeanCreator<MutinySqlClient> {

    @Override
    public MutinySqlClient create(SyntheticCreationalContext<MutinySqlClient> context) {
        var name = (String) context.getParams().get(ReactiveSqlClientCreator.DATA_SOURCE_NAME);
        return new MutinySqlClient(context.getInjectedReference(ReactiveJSqlClient.class,
                ReactiveDataSourceUtil.qualifier(name)));
    }
}
