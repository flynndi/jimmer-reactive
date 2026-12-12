package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient;
import io.quarkus.arc.BeanCreator;
import io.quarkus.arc.SyntheticCreationalContext;
import io.quarkus.reactive.datasource.runtime.ReactiveDataSourceUtil;

public final class ReactiveKSqlClientCreator implements BeanCreator<ReactiveKSqlClient> {

    @Override
    public ReactiveKSqlClient create(SyntheticCreationalContext<ReactiveKSqlClient> context) {
        var name = (String) context.getParams().get(ReactiveSqlClientCreator.DATA_SOURCE_NAME);
        return new ReactiveKSqlClient(context.getInjectedReference(ReactiveJSqlClient.class,
                ReactiveDataSourceUtil.qualifier(name)));
    }
}
