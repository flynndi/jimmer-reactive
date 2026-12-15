package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import java.util.function.Consumer;

import jakarta.enterprise.util.TypeLiteral;

import org.babyfish.jimmer.sql.cache.CacheAbandonedCallback;
import org.babyfish.jimmer.sql.meta.DefaultDatabaseSchemaStrategy;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.JimmerExecutionBeans;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.JimmerLanguageBeans;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.JimmerMetadataBeans;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.JimmerProviderBeans;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.SqlClientBeans;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.event.QuarkusEventDispatcher;
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveSqlClientConfig;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.arc.ActiveResult;
import io.quarkus.arc.Arc;
import io.quarkus.arc.BeanCreator;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.arc.SyntheticCreationalContext;
import io.quarkus.reactive.datasource.runtime.ReactiveDataSourceUtil;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.smallrye.config.Config;
import io.vertx.sqlclient.Pool;

public final class ReactiveSqlClientCreator implements BeanCreator<ReactiveJSqlClient> {
    public static final String DATA_SOURCE_NAME = "dataSourceName";
    public static final String DB_KIND = "dbKind";
    public static final String DB_VERSION = "dbVersion";
    private static final TypeLiteral<InjectableInstance<Pool>> POOL_INSTANCE = new TypeLiteral<>() {
    };

    private static final TypeLiteral<InjectableInstance<ReactiveCacheFlusher>> FLUSHER = new TypeLiteral<>() {
    };
    private static final TypeLiteral<Consumer<ReactiveJSqlClient.Builder>> BUILDER = new TypeLiteral<>() {
    };

    public static ActiveResult checkActive(String name) {
        var config = Config.get().getConfigMapping(JimmerReactiveConfig.class).dataSources().get(name);
        if (!config.active()) {
            return ActiveResult.inactive("Jimmer was deactivated by setting '" +
                    JimmerConfigValidator.property(name, "active") + "' to false.");
        }
        var pools = ReactiveDataSourceUtil.dataSourceInstance(name);
        if (pools.isUnsatisfied()) {
            return ActiveResult.inactive("No reactive Pool for Jimmer data source '" + name +
                    "'. Check the Quarkus reactive database client dependency.");
        }
        return pools.getHandle().getBean().checkActive();
    }

    @Override
    public ReactiveJSqlClient create(SyntheticCreationalContext<ReactiveJSqlClient> context) {
        var name = (String) context.getParams().get(DATA_SOURCE_NAME);
        var config = context.getInjectedReference(JimmerReactiveConfig.class).dataSources().get(name);
        try {
            var beans = new SqlClientBeans(Arc.requireContainer(), name,
                    context.getInjectedReference(SqlClientBeans.Dependencies.class));
            var pool = pool(context, name);
            var builder = ReactiveJSqlClient.newBuilder();
            configure(builder, config);
            context.getInjectedReference(JimmerReactiveBuildTimeConfig.class).dataSources().get(name)
                    .triggerType().ifPresent(builder::setTriggerType);
            builder.addInitializers(QuarkusEventDispatcher.initializer(beans));
            boolean transactionCacheEnabled = config.transactionCache().enabled();
            builder.setCacheFactory(name, transactionCacheEnabled ? beans.optional(ReactiveCacheFactory.class) : null);
            if (transactionCacheEnabled) {
                var callbacks = beans.matching(CacheAbandonedCallback.class);
                if (callbacks.isEmpty())
                    callbacks.add(CacheAbandonedCallback.log());
                builder.addCacheAbandonedCallbacks(callbacks);
            }
            JimmerMetadataBeans.configure(beans, builder, config,
                    (DatabaseProduct) context.getParams().get(DB_KIND), (String) context.getParams().get(DB_VERSION));
            JimmerProviderBeans.configure(beans, builder);
            context.getInjectedReference(JimmerLanguageBeans.class).configure(beans, builder);
            context.getInjectedReference(JimmerExecutionBeans.class).configure(beans, builder);
            var block = beans.optional(BUILDER);
            if (block != null) {
                block.accept(builder);
            }
            // Quarkus owns the transactional pool and cache even after application customizers run.
            var operator = transactionCacheEnabled
                    ? context.getInjectedReference(FLUSHER, ReactiveDataSourceUtil.qualifier(name)).get().operator()
                    : null;
            builder.addCustomizers(b -> b
                    .setConnectionManager(VertxReactiveConnection.manager(new JimmerTransactionalPool(pool, name)))
                    // Even the first SELECT can enlist the transaction in this named pool.
                    .setSlaveConnectionManager(null)
                    .setTransactionCacheOperator(operator));
            try {
                return builder.build();
            } catch (ReactiveTransactionCacheOperator.DialectMismatchException ex) {
                throw new ConfigurationException(JimmerConfigValidator.property(name, "transaction-cache.enabled") +
                        ": " + ex.getMessage());
            }
        } catch (RuntimeException | Error ex) {
            // A failed synthetic bean has no instance on which ArC can invoke destruction.
            context.release();
            throw ex;
        }
    }

    public static Pool pool(SyntheticCreationalContext<?> context, String name) {
        return context.getInjectedReference(POOL_INSTANCE, ReactiveDataSourceUtil.qualifier(name)).get();
    }

    static void configure(ReactiveJSqlClient.Builder builder, JimmerDataSourceRuntimeConfig config) {
        ReactiveSqlClientConfig.configure(builder, config);
        config.maxJoinFetchDepth().ifPresent(builder::setMaxJoinFetchDepth);
        config.defaultBatchSize().ifPresent(builder::setDefaultBatchSize);
        config.defaultListBatchSize().ifPresent(builder::setDefaultListBatchSize);
        config.offsetOptimizingThreshold().ifPresent(builder::setOffsetOptimizingThreshold);
        config.defaultSchema()
                .ifPresent(schema -> builder.setDatabaseSchemaStrategy(new DefaultDatabaseSchemaStrategy(schema)));
        config.executorContextPrefixes().ifPresent(builder::setExecutorContextPrefixes);
    }
}
