package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.arc.BeanCreator;
import io.quarkus.arc.SyntheticCreationalContext;
import io.vertx.sqlclient.Pool;

public final class ReactiveSqlClientCreator implements BeanCreator<ReactiveJSqlClient> {

    @Override
    public ReactiveJSqlClient create(SyntheticCreationalContext<ReactiveJSqlClient> context) {
        var config = context.getInjectedReference(JimmerReactiveConfig.class);
        var builder = ReactiveJSqlClient.newBuilder()
                .setDialect(new VertxPostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(context.getInjectedReference(Pool.class)))
                .setInListPaddingEnabled(config.inListPaddingEnabled())
                .setExpandedInListPaddingEnabled(config.expandedInListPaddingEnabled())
                .setMutationTransactionRequired(config.mutationTransactionRequired())
                .setConstraintViolationTranslatable(config.constraintViolationTranslatable());
        config.maxJoinFetchDepth().ifPresent(builder::setMaxJoinFetchDepth);
        config.defaultBatchSize().ifPresent(builder::setDefaultBatchSize);
        config.defaultListBatchSize().ifPresent(builder::setDefaultListBatchSize);
        return builder.build();
    }
}
