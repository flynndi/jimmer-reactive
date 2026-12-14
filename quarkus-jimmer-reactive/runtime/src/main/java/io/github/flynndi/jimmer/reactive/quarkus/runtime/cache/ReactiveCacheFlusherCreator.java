package io.github.flynndi.jimmer.reactive.quarkus.runtime.cache;

import jakarta.enterprise.util.TypeLiteral;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.cache.TransactionCacheTargets;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerConfigValidator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveConfig;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.ReactiveSqlClientCreator;
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;
import io.quarkus.arc.ActiveResult;
import io.quarkus.arc.BeanCreator;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.arc.SyntheticCreationalContext;
import io.quarkus.reactive.datasource.runtime.ReactiveDataSourceUtil;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.smallrye.config.Config;
import io.vertx.core.Vertx;

public final class ReactiveCacheFlusherCreator implements BeanCreator<ReactiveCacheFlusherImpl> {
    private static final TypeLiteral<InjectableInstance<ReactiveCacheInvalidator>> SINK = new TypeLiteral<>() {
    };
    private static final TypeLiteral<InjectableInstance<ReactiveJSqlClient>> CLIENT = new TypeLiteral<>() {
    };

    public static ActiveResult checkActive(String name) {
        var config = Config.get().getConfigMapping(JimmerReactiveConfig.class).dataSources().get(name);
        return config.transactionCache().enabled() ? ReactiveSqlClientCreator.checkActive(name)
                : ActiveResult.inactive("Transaction cache is disabled for Jimmer data source '" + name + "'");
    }

    @Override
    public ReactiveCacheFlusherImpl create(SyntheticCreationalContext<ReactiveCacheFlusherImpl> context) {
        var name = (String) context.getParams().get(ReactiveSqlClientCreator.DATA_SOURCE_NAME);
        if (context.getParams().get(ReactiveSqlClientCreator.DB_KIND) != DatabaseProduct.POSTGRESQL) {
            throw new ConfigurationException(JimmerConfigValidator.property(name, "transaction-cache.enabled") +
                    " requires a PostgreSQL data source");
        }
        var qualifier = ReactiveDataSourceUtil.qualifier(name);
        var config = context.getInjectedReference(JimmerReactiveConfig.class).dataSources().get(name);
        var sink = context.getInjectedReference(SINK, qualifier);
        if (sink.isAmbiguous()) {
            throw new ConfigurationException("Multiple ReactiveCacheInvalidators for Jimmer data source '" + name + "'");
        }
        // The client itself requires this flusher's operator, so defer resolving it until startup.
        var client = context.getInjectedReference(CLIENT, qualifier);
        var targets = new TransactionCacheTargets(
                () -> client.get().getCaches(), sink.isResolvable() ? sink.getHandle()::get : null);
        return new ReactiveCacheFlusherImpl(name, context.getInjectedReference(Vertx.class),
                ReactiveSqlClientCreator.pool(context, name), config, targets);
    }
}
