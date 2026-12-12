package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.JimmerExecutionBeans;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.JimmerLanguageBeans;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.JimmerMetadataBeans;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.JimmerProviderBeans;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.SqlClientBeans;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.event.QuarkusEventDispatcher;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.arc.ActiveResult;
import io.quarkus.arc.Arc;
import io.quarkus.arc.BeanCreator;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.arc.SyntheticCreationalContext;
import io.quarkus.reactive.datasource.runtime.ReactiveDataSourceUtil;
import io.smallrye.config.Config;
import io.vertx.sqlclient.Pool;
import jakarta.enterprise.util.TypeLiteral;
import org.babyfish.jimmer.sql.cache.CacheAbandonedCallback;
import org.babyfish.jimmer.sql.meta.DefaultDatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;

import java.util.function.Consumer;

public final class ReactiveSqlClientCreator implements BeanCreator<ReactiveJSqlClient> {
    public static final String DATA_SOURCE_NAME = "dataSourceName";
    private static final TypeLiteral<InjectableInstance<Pool>> POOL_INSTANCE = new TypeLiteral<>() {};

    private static final TypeLiteral<InjectableInstance<ReactiveCacheFlusher>> FLUSHER = new TypeLiteral<>() {};
    private static final TypeLiteral<Consumer<ReactiveJSqlClient.Builder>> BUILDER = new TypeLiteral<>() {};

    public static ActiveResult checkActive(String name) {
        var config = Config.get().getConfigMapping(JimmerReactiveConfig.class).dataSources().get(name);
        if (!config.active()) {
            return ActiveResult.inactive("Jimmer was deactivated by setting '" +
                    JimmerConfigValidator.property(name, "active") + "' to false.");
        }
        return ReactiveDataSourceUtil.dataSourceInstance(name).getHandle().getBean().checkActive();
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
            if (config.transactionCache().enabled()) {
                var factory = beans.optional(ReactiveCacheFactory.class);
                if (factory != null) builder.setCacheFactory(name, factory);
                var callbacks = beans.matching(CacheAbandonedCallback.class);
                if (callbacks.isEmpty()) callbacks.add(CacheAbandonedCallback.log());
                builder.addCacheAbandonedCallbacks(callbacks);
            }
            JimmerMetadataBeans.configure(beans, builder, config);
            JimmerProviderBeans.configure(beans, builder);
            context.getInjectedReference(JimmerLanguageBeans.class).configure(beans, builder);
            context.getInjectedReference(JimmerExecutionBeans.class).configure(beans, builder);
            var block = beans.optional(BUILDER);
            if (block != null) {
                block.accept(builder);
            }
            // Quarkus owns the transactional pool and cache even after application customizers run.
            var operator = config.transactionCache().enabled() ?
                    context.getInjectedReference(FLUSHER, ReactiveDataSourceUtil.qualifier(name)).get().operator() : null;
            builder.addCustomizers(b -> b
                    .setConnectionManager(VertxReactiveConnection.manager(new JimmerTransactionalPool(pool, name)))
                    // Even the first SELECT can enlist the transaction in this named pool.
                    .setSlaveConnectionManager(null)
                    .setTransactionCacheOperator(operator));
            return builder.build();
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
        builder.setDefaultReferenceFetchType(config.defaultReferenceFetchType())
                .setDefaultEnumStrategy(config.defaultEnumStrategy())
                .setForeignKeyEnabledByDefault(config.isForeignKeyEnabledByDefault())
                .setReverseSortOptimizationEnabled(config.reverseSortOptimizationEnabled())
                .setDefaultDissociateActionCheckable(config.defaultDissociationActionCheckable())
                .setIdOnlyTargetCheckingLevel(config.idOnlyTargetCheckingLevel())
                .setTargetTransferable(config.targetTransferable())
                .setDissociationLogicalDeleteEnabled(config.dissociationLogicalDeleteEnabled())
                .setMaxCommandJoinCount(config.maxCommandJoinCount())
                .setSqlLoggingEnabled(config.showSql())
                .setInListPaddingEnabled(config.inListPaddingEnabled())
                .setExpandedInListPaddingEnabled(config.expandedInListPaddingEnabled())
                .setMutationTransactionRequired(config.mutationTransactionRequired())
                .setConstraintViolationTranslatable(config.constraintViolationTranslatable());
        config.maxJoinFetchDepth().ifPresent(builder::setMaxJoinFetchDepth);
        config.defaultBatchSize().ifPresent(builder::setDefaultBatchSize);
        config.defaultListBatchSize().ifPresent(builder::setDefaultListBatchSize);
        config.offsetOptimizingThreshold().ifPresent(builder::setOffsetOptimizingThreshold);
        config.defaultSchema().ifPresent(schema -> builder.setDatabaseSchemaStrategy(new DefaultDatabaseSchemaStrategy(schema)));
        config.executorContextPrefixes().ifPresent(builder::setExecutorContextPrefixes);
        if (config.prettySql()) {
            builder.setSqlFormatter(config.inlineSqlVariables() ? SqlFormatter.INLINE_PRETTY : SqlFormatter.PRETTY);
        }
    }
}
