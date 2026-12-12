package io.github.flynndi.jimmer.reactive.quarkus.runtime.cache;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.ReactiveSqlClientCreator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveConfig;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerConfigValidator;
import io.quarkus.arc.ActiveResult;
import io.quarkus.arc.BeanCreator;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.arc.SyntheticCreationalContext;
import io.quarkus.reactive.datasource.runtime.ReactiveDataSourceUtil;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.smallrye.config.Config;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import jakarta.enterprise.util.TypeLiteral;

public final class ReactiveCacheFlusherCreator implements BeanCreator<ReactiveCacheFlusherImpl> {
    private static final TypeLiteral<InjectableInstance<ReactiveCacheInvalidator>> SINK = new TypeLiteral<>() {};

    public static ActiveResult checkActive(String name) {
        var config = Config.get().getConfigMapping(JimmerReactiveConfig.class).dataSources().get(name);
        return config.transactionCache().enabled() ? ReactiveSqlClientCreator.checkActive(name) :
                ActiveResult.inactive("Transaction cache is disabled for Jimmer data source '" + name + "'");
    }

    @Override
    public ReactiveCacheFlusherImpl create(SyntheticCreationalContext<ReactiveCacheFlusherImpl> context) {
        var name = (String) context.getParams().get(ReactiveSqlClientCreator.DATA_SOURCE_NAME);
        var qualifier = ReactiveDataSourceUtil.qualifier(name);
        var config = context.getInjectedReference(JimmerReactiveConfig.class).dataSources().get(name);
        JimmerConfigValidator.validate(name, config);
        var sink = context.getInjectedReference(SINK, qualifier);
        if (!sink.isResolvable()) {
            throw new ConfigurationException("Expected one ReactiveCacheInvalidator for Jimmer data source '" + name + "'");
        }
        var operator = new ReactiveTransactionCacheOperator(name, config.defaultSchema().orElse(null),
                config.transactionCache().batchSize(), sink.get());
        return new ReactiveCacheFlusherImpl(name, context.getInjectedReference(Vertx.class),
                ReactiveSqlClientCreator.pool(context, name),
                operator, config.transactionCache().flushInterval().toMillis());
    }
}
